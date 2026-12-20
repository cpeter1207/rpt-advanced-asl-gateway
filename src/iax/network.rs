//! Bind the same ordinary IAX and packet jitter capabilities as standalone.
use super::{IaxClient, IaxError, IaxPeer, IaxServer, executor::Executor};
use libloading::Library;
use rptadv_jitter_client::{JITTER_LIBRARY_NAME, Jitter};
use std::{ffi::c_void, path::Path};

/// The executor must retire before the client releases its provider libraries.
pub struct Network {
    executor: Executor,
    client: IaxClient,
    jitter: *const c_void,
}

impl Network {
    /// Load the administrator-selected provider directory, never any request path.
    ///
    /// # Safety
    /// The runtime search path and installation directory must contain trusted
    /// native implementations of their advertised descriptors.
    pub unsafe fn load(directory: &Path) -> Result<Self, IaxError> {
        let client = IaxClient::load(Path::new("librptadviax2.so.2"))?;
        let library = client.0.library.as_ref().ok_or(IaxError::Load)?;
        // SAFETY: retain the exact IAX client code until after executor shutdown.
        let executor = unsafe {
            let get = library
                .get::<unsafe extern "C" fn() -> *const c_void>(
                    b"rptadv_iax2_async_descriptor_v1\0",
                )
                .map_err(|_| IaxError::MissingSymbol)?;
            Executor::new(get()).map_err(|_| IaxError::IncompatibleAdapter)?
        };
        executor.ordinary.ok_or(IaxError::IncompatibleAdapter)?;
        // SAFETY: probe the installed descriptor before retaining it with every peer.
        let provider = unsafe { Library::new(directory.join(JITTER_LIBRARY_NAME)) }
            .map_err(|_| IaxError::Load)?;
        let jitter = unsafe {
            let get = provider
                .get::<unsafe extern "C" fn() -> *const c_void>(
                    b"rptadv_jitter_adapter_descriptor_v1\0",
                )
                .map_err(|_| IaxError::MissingSymbol)?;
            let pointer = get();
            Jitter::new_at_rate(pointer, 8000, 160, 65503)
                .map_err(|_| IaxError::IncompatibleAdapter)?;
            pointer
        };
        let client = client.with_provider_libraries([provider].into())?;
        Ok(Self {
            executor,
            client,
            jitter,
        })
    }

    /// Share the checked catalog for dial, listener and peer handles.
    pub fn client(&self) -> &IaxClient {
        &self.client
    }

    /// Check the descriptor before taking a listener offer or dialing a peer.
    pub fn supports_radio_ingress(&self) -> bool {
        self.executor.radio_ingress.is_some() && self.executor.radio_rendered.is_some()
    }

    /// Attach an admitted socket to the sole native network executor.
    pub fn enable_listener(&self, server: &mut IaxServer) -> Result<(), IaxError> {
        server.enable_async(&self.executor)
    }

    /// Install jitter on the uniquely held peer before any executor can poll it.
    pub fn prepare_managed_playout(
        &self,
        peer: &mut IaxPeer,
        delays: crate::iax::playout::Delays,
    ) -> Result<crate::iax::playout::PlayoutControl, IaxError> {
        if !peer.shares_catalog(&self.client) || peer.playout.is_some() {
            return Err(IaxError::Operation);
        }
        let setter = self
            .executor
            .ordinary
            .ok_or(IaxError::IncompatibleAdapter)?;
        let raw = peer.raw_handle();
        // SAFETY: this retained matching client/catalog creates the unique negotiated peer.
        // The caller has not yet handed it to the shared executor.
        unsafe {
            self.executor
                .configure_jitter(raw, self.jitter)
                .map_err(|_| IaxError::Operation)?;
            if !delays.apply(setter, raw) {
                return Err(IaxError::Operation);
            }
        }
        let (owner, control) = crate::iax::playout::Owner::new(setter);
        peer.playout = Some(owner);
        peer.radio_read = self.executor.radio_ingress;
        peer.radio_rendered_read = self.executor.radio_rendered;
        Ok(control)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::iax::{playout::Delays, tests::runtime_test_peer};

    #[test]
    fn reject_unowned_repeated_and_refused_playout_setup() {
        unsafe extern "C" fn configure(_: *mut c_void, _: *const c_void) -> i32 {
            0
        }
        unsafe extern "C" fn set(_: *mut c_void, _: u32, initial: u32, _: u32) -> i32 {
            i32::from(initial == 50)
        }
        let mut peer = runtime_test_peer();
        let mut host = Network {
            executor: Executor::playout_fixture(configure, set),
            client: peer._owner.clone(),
            jitter: std::ptr::null(),
        };
        unsafe extern "C" fn radio(_: *mut c_void, _: *mut crate::iax::executor::RadioRaw) -> i32 {
            0
        }
        unsafe extern "C" fn rendered(
            _: *mut c_void,
            _: *mut crate::iax::executor::RenderedRaw,
        ) -> i32 {
            0
        }
        assert!(!host.supports_radio_ingress());
        host.executor.radio_ingress = Some(radio);
        assert!(!host.supports_radio_ingress());
        host.executor.radio_rendered = Some(rendered);
        assert!(host.supports_radio_ingress());
        host.executor.radio_ingress = None;
        assert!(!host.supports_radio_ingress());
        host.executor.radio_rendered = None;
        let original = Delays::new(20, 40, 100).unwrap();
        assert!(
            host.prepare_managed_playout(&mut runtime_test_peer(), original)
                .is_err()
        );
        assert!(
            host.prepare_managed_playout(&mut peer, Delays::new(20, 50, 100).unwrap())
                .is_err()
        );
        let _control = host.prepare_managed_playout(&mut peer, original).unwrap();
        assert!(host.prepare_managed_playout(&mut peer, original).is_err());
    }
}
