//! The real verifiers a deployment wires behind the Proof Verifier, on
//! anvil: a Notary Service, X's verifier paying it, and Google's verifier
//! with its JWT root list, each behind its proxy, with the Honk verifiers
//! their circuits pin. Each change an owner can make to them is one call
//! here, returning the block it landed in.

use alloy::{
    primitives::{
        Address,
        Bytes,
        U256,
    },
    providers::{
        DynProvider,
        Provider,
    },
};
use libid_contracts::{
    bindings::ceremony::{
        GoogleJwtRoots,
        GooglePlatformVerifier,
        NotaryService::{
            self,
            NotaryServiceInstance,
        },
        XPlatformVerifier,
    },
    circuits::{
        deploy_honk_verifier,
        Circuit,
    },
    deploy::{
        deploy_behind_proxy,
        upgrade_uups,
    },
    platform_verifier::{
        deploy_platform_verifier,
        Initializer,
        OidcRoots,
        TlsNotaryRoots,
    },
    Artifacts,
};

use crate::libid::Transacts;

/// The crate's compiled contracts, the ones a deployment ships.
const ARTIFACTS: Artifacts = Artifacts::embedded();

/// The X and Google verifiers and what they are wired to, owned by `owner`.
pub struct Verifiers {
    /// The Notary Service X's verifier pays.
    pub notary: NotaryServiceInstance<DynProvider>,
    /// `XPlatformVerifier`, behind its proxy.
    pub x: Address,
    /// `GooglePlatformVerifier`, behind its proxy.
    pub google: Address,
    /// The JWT root list Google's verifier reads.
    pub jwt_roots: Address,
    owner: Address,
    bearer_link: Address,
}

impl Verifiers {
    /// Deploy and wire them, X's Notary Service charging `notary_fee` per
    /// attestation.
    pub async fn deploy(
        provider: &DynProvider,
        owner: Address,
        notary_fee: U256,
    ) -> Self {
        let notary = NotaryService::new(
            provider.deploy_notary(owner, notary_fee).await,
            provider.clone(),
        );
        let bearer_link =
            deploy_honk_verifier(provider, &ARTIFACTS, Circuit::BearerLink, None)
                .await
                .expect("deploy the bearer-link Honk verifier");
        let x = deploy_platform_verifier(
            provider,
            &ARTIFACTS,
            &Initializer::X(TlsNotaryRoots {
                owner,
                notary_service: *notary.address(),
                honk_verifier: bearer_link,
            }),
            None,
        )
        .await
        .expect("deploy X's verifier");
        let oidc_google =
            deploy_honk_verifier(provider, &ARTIFACTS, Circuit::OidcGoogle, None)
                .await
                .expect("deploy the Google Honk verifier");
        let jwt_roots = provider.deploy_jwt_roots(owner, *notary.address()).await;
        let google = deploy_platform_verifier(
            provider,
            &ARTIFACTS,
            &Initializer::Google(OidcRoots {
                owner,
                honk_verifier: oidc_google,
                jwt_roots,
            }),
            None,
        )
        .await
        .expect("deploy Google's verifier");
        Self {
            notary,
            x,
            google,
            jwt_roots,
            owner,
            bearer_link,
        }
    }

    /// The Notary Service's owner sets its fee.
    pub async fn set_notary_fee(&self, fee: U256) -> u64 {
        let request = self.notary.setFee(fee).into_transaction_request();
        self.provider().block_of(request).await
    }

    /// The Notary Service's owner trusts `key`.
    pub async fn trust_notary(&self, key: Address) -> u64 {
        let request = self.notary.setNotary(key, true).into_transaction_request();
        self.provider().block_of(request).await
    }

    /// A second Notary Service charging `fee`, and X's verifier pointed at
    /// it.
    pub async fn move_x_to_new_notary(&self, fee: U256) -> (Address, u64) {
        let provider = self.provider();
        let notary = provider.deploy_notary(self.owner, fee).await;
        let request = XPlatformVerifier::new(self.x, provider)
            .setTrustRoots(notary, self.bearer_link)
            .into_transaction_request();
        (notary, provider.block_of(request).await)
    }

    /// A second JWT root list, and Google's verifier pointed at it.
    pub async fn move_google_to_new_roots(&self) -> (Address, u64) {
        let provider = self.provider();
        let roots = provider
            .deploy_jwt_roots(self.owner, *self.notary.address())
            .await;
        let request = GooglePlatformVerifier::new(self.google, provider)
            .setJwtRoots(roots)
            .into_transaction_request();
        (roots, provider.block_of(request).await)
    }

    /// X's verifier upgraded to a fresh copy of its implementation.
    pub async fn upgrade_x(&self) -> u64 {
        let provider = self.provider();
        upgrade_uups(
            provider,
            &ARTIFACTS,
            self.x,
            "XPlatformVerifier",
            Bytes::new(),
            None,
        )
        .await
        .expect("upgrade X's verifier");
        provider
            .get_block_number()
            .await
            .expect("the upgrade's block")
    }

    fn provider(&self) -> &DynProvider {
        self.notary.provider()
    }
}

/// What deploys the protocol contracts.
trait DeploysProtocol {
    /// A Notary Service behind its proxy, charging `fee`.
    async fn deploy_notary(&self, owner: Address, fee: U256) -> Address;

    /// A Google JWT root list behind its proxy, reading through `notary`.
    async fn deploy_jwt_roots(&self, owner: Address, notary: Address) -> Address;
}

impl DeploysProtocol for DynProvider {
    async fn deploy_notary(&self, owner: Address, fee: U256) -> Address {
        deploy_behind_proxy(
            self,
            &ARTIFACTS,
            "NotaryService",
            &NotaryService::initializeCall {
                owner_: owner,
                notary_: owner,
                fee_: fee,
            },
            None,
        )
        .await
        .expect("deploy a Notary Service")
    }

    async fn deploy_jwt_roots(&self, owner: Address, notary: Address) -> Address {
        deploy_behind_proxy(
            self,
            &ARTIFACTS,
            "GoogleJwtRoots",
            &GoogleJwtRoots::initializeCall {
                owner_: owner,
                notary_: notary,
            },
            None,
        )
        .await
        .expect("deploy a JWT root list")
    }
}
