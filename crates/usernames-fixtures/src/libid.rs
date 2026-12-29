//! The libid contracts on anvil, wired as a deployment wires them: the
//! crate's `IdentityRegistry`, `CeremonyProofVerifier` and `HandleEscrow`
//! behind their proxies and the `ReferralSplitter` beside them, with the
//! crate's `StubPlatformVerifier` (feature `testing`) standing in for each
//! platform's proof check.

use std::future::Future;

use alloy::{
    network::TransactionBuilder,
    node_bindings::{
        Anvil,
        AnvilInstance,
    },
    primitives::{
        Address,
        Bytes,
        B256,
        U256,
    },
    providers::{
        bindings::IMulticall3,
        ext::AnvilApi,
        DynProvider,
        Provider,
        ProviderBuilder,
        MULTICALL3_ADDRESS,
    },
    rpc::types::{
        TransactionReceipt,
        TransactionRequest,
    },
    sol_types::{
        SolCall,
        SolConstructor,
        SolValue,
    },
};
use libid_contracts::{
    bindings::{
        ceremony::CeremonyProofVerifier,
        escrow::HandleEscrow::{
            self,
            HandleEscrowInstance,
        },
        identity::IdentityRegistry::{
            self,
            IdentityRegistryInstance,
        },
        referral::{
            ReferralSplitter::{
                self,
                ReferralSplitterInstance,
            },
            ReferralSplitterV2,
        },
    },
    deploy::{
        deploy_behind_proxy,
        deploy_proxy,
        deploy_with_ctor,
    },
    testing::{
        deploy_stub_platform_verifier,
        stub_payload,
        StubPayload,
        StubPlatformVerifier::{
            self,
            StubPlatformVerifierInstance,
        },
    },
    Artifacts,
};
use url::Url;
use usernames_core::{
    chain::{
        Contracts,
        Splitter,
        Splitters,
    },
    nodes::KnownPlatform,
};

/// The Proof Verifier's slot each platform's stub fills.
const VERIFIER_VERSION: u16 = 1;

/// The ceremony version every stubbed proof reports.
pub const CEREMONY_VERSION: u16 = 1;

/// Where a bind's service fee goes.
pub const FEE_RECEIVER: Address = Address::repeat_byte(0xFE);

/// Where the splitter sends every part of a fee that is not a delivered
/// share.
pub const TREASURY: Address = Address::repeat_byte(0x7E);

/// The referrer's part of a referred fee, in basis points.
pub const SHARE_BPS: u16 = 3_000;

/// What a bind through the splitter pays as deployed: exactly this, with a
/// referral or without.
pub const BIND_FEE: u64 = 10_000;

/// Runtime code that reverts every call: a holder wallet that refuses
/// payment (`PUSH0 PUSH0 REVERT`).
const REFUSES: [u8; 3] = [0x5f, 0x5f, 0xfd];

/// The crate's compiled contracts, the ones a deployment ships.
const ARTIFACTS: Artifacts = Artifacts::embedded();

/// The platforms a stub verifies.
const PLATFORMS: [KnownPlatform; 2] = [KnownPlatform::X, KnownPlatform::Google];

/// A handle as a payer or a holder types it: its platform and its text, in
/// any case.
#[derive(Debug, Clone, Copy)]
pub struct Handle(pub KnownPlatform, pub &'static str);

/// What a stubbed proof reports: the account, the handle it goes by, and
/// when the platform was read.
#[derive(Debug, Clone, Copy)]
pub struct Proof {
    /// The handle the account goes by.
    pub handle: Handle,
    /// The account's user id on the platform.
    pub id: &'static str,
    /// When the platform was read, in seconds since the epoch.
    pub observed_at: u64,
}

/// What a bind tells the chain about the handle it proves.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Disclose {
    /// `bindPrivately`: nodes only.
    Nothing,
    /// `bind` with the handle's text.
    Text,
    /// `bind` with the text, as the holder's name.
    Name,
}

/// Anvil on one chain id, and a provider whose wallet holds every dev
/// account's key.
pub struct Node {
    /// A provider that signs as any dev account.
    pub provider: DynProvider,
    instance: AnvilInstance,
}

impl Node {
    /// Anvil on `chain`; the test fails when anvil does not start.
    pub fn spawn(chain: u64) -> Self {
        Self::of(Anvil::new().chain_id(chain))
    }

    /// Anvil on `chain` with dev accounts derived from `seed`: the same on
    /// every chain spawned with that seed, and no other suite's.
    pub fn spawn_seeded(chain: u64, seed: u64) -> Self {
        Self::of(
            Anvil::new()
                .chain_id(chain)
                .args(["--mnemonic-seed-unsafe".to_string(), seed.to_string()]),
        )
    }

    /// Anvil on `chain` whose `safe` block trails the head by `slots`
    /// blocks and whose `finalized` block by twice that.
    pub fn spawn_with_epoch(chain: u64, slots: u64) -> Self {
        Self::of(
            Anvil::new()
                .chain_id(chain)
                .args(["--slots-in-an-epoch".to_string(), slots.to_string()]),
        )
    }

    fn of(anvil: Anvil) -> Self {
        let instance = anvil
            .try_spawn()
            .expect("anvil not on PATH: the chain suites run against anvil");
        // Each nonce is read from the node: a rolled back chain takes back
        // the ones its removed transactions used.
        let provider = ProviderBuilder::new()
            .disable_recommended_fillers()
            .with_gas_estimation()
            .with_simple_nonce_management()
            .fetch_chain_id()
            .wallet(instance.wallet().expect("anvil's dev accounts"))
            .connect_http(instance.endpoint_url())
            .erased();
        Self { provider, instance }
    }

    /// The JSON-RPC endpoint an indexer dials.
    pub fn rpc(&self) -> Url {
        self.instance.endpoint_url()
    }

    /// The dev accounts; the first deploys.
    pub fn accounts(&self) -> &[Address] {
        self.instance.addresses()
    }
}

/// The deployed contracts, and the stubs that verify for them.
pub struct Libid {
    /// The `IdentityRegistry`, behind its proxy.
    pub registry: IdentityRegistryInstance<DynProvider>,
    /// The `HandleEscrow`, behind its proxy.
    pub escrow: HandleEscrowInstance<DynProvider>,
    /// The `ReferralSplitter` binds pay now, paying through the escrow.
    pub splitter: ReferralSplitterInstance<DynProvider>,
    /// The splitters listed before it, and the first block it is read from.
    earlier_splitters: Vec<Splitter>,
    splitter_from: u64,
    /// The `CeremonyProofVerifier` the registry checks proofs with.
    pub proof_verifier: Address,
    /// The escrow's address for the chain's own coin.
    pub native: Address,
    /// The block the registry's proxy was deployed in.
    pub deployed_at: u64,
    stubs: Vec<(KnownPlatform, StubPlatformVerifierInstance<DynProvider>)>,
    /// Proofs so far, which keeps each one's authorization nonce unique.
    proofs: u64,
}

impl Libid {
    /// The deployed registry, escrow and splitter, as an indexer follows
    /// them.
    pub fn contracts(&self) -> Contracts {
        Contracts {
            registry: *self.registry.address(),
            escrow: Some(*self.escrow.address()),
            referral_splitters: Splitters::try_from(
                self.earlier_splitters
                    .iter()
                    .copied()
                    .chain([Splitter {
                        address: *self.splitter.address(),
                        from_block: self.splitter_from,
                    }])
                    .collect::<Vec<_>>(),
            )
            .expect("each splitter starts after the one before"),
        }
    }

    /// As [`Libid::contracts`], without the splitter binds pay now: the list
    /// of a deployment that has not added it yet.
    pub fn contracts_before_the_splitter(&self) -> Contracts {
        Contracts {
            referral_splitters: Splitters::try_from(self.earlier_splitters.clone())
                .expect("each splitter starts after the one before"),
            ..self.contracts()
        }
    }

    /// Deploy and wire the contracts, owned by `owner`: X and Google, each
    /// verified by a stub.
    pub async fn deploy(provider: &DynProvider, owner: Address) -> Self {
        provider.install_multicall3().await;
        let registry = IdentityRegistry::new(
            provider.deploy_registry(owner).await,
            provider.clone(),
        );
        let deployed_at = provider.get_block_number().await.expect("block");
        let proof_verifier = CeremonyProofVerifier::new(
            deploy_behind_proxy(
                provider,
                &ARTIFACTS,
                "CeremonyProofVerifier",
                &CeremonyProofVerifier::initializeCall { owner_: owner },
                None,
            )
            .await
            .expect("deploy the Proof Verifier"),
            provider.clone(),
        );
        let wire = registry
            .setProofVerifier(*proof_verifier.address())
            .into_transaction_request();
        provider.mined(wire).await;

        let mut stubs = Vec::new();
        for platform in PLATFORMS {
            let stub = deploy_stub_platform_verifier(
                provider,
                &ARTIFACTS,
                platform.id(),
                U256::ZERO,
                None,
            )
            .await
            .expect("deploy a stub verifier");
            let wire = proof_verifier
                .setVerifier(platform.id(), VERIFIER_VERSION, stub)
                .into_transaction_request();
            provider.mined(wire).await;
            stubs.push((platform, StubPlatformVerifier::new(stub, provider.clone())));
        }

        let escrow = HandleEscrow::new(
            provider.deploy_escrow(owner, *registry.address()).await,
            provider.clone(),
        );
        let native = escrow.NATIVE().call().await.expect("the native token");
        let splitter = ReferralSplitter::new(
            provider
                .deploy_splitter(owner, *registry.address(), *escrow.address())
                .await,
            provider.clone(),
        );
        Self {
            registry,
            escrow,
            splitter,
            earlier_splitters: Vec::new(),
            splitter_from: 0,
            proof_verifier: *proof_verifier.address(),
            native,
            deployed_at,
            stubs,
            proofs: 0,
        }
    }

    /// Point the platform's stub at what `proof` reports; the payload of
    /// `holder`'s bind of it.
    pub async fn prove(&mut self, holder: Address, proof: Proof) -> Bytes {
        self.proofs += 1;
        let Handle(platform, handle) = proof.handle;
        let (_, stub) = self
            .stubs
            .iter()
            .find(|(p, _)| *p == platform)
            .expect("a stub verifies the platform");
        let provider = self.registry.provider();
        provider
            .mined(
                stub.set(proof.id.into(), handle.into())
                    .into_transaction_request(),
            )
            .await;
        provider
            .mined(
                stub.setObservedAt(proof.observed_at)
                    .into_transaction_request(),
            )
            .await;

        stub_payload(&StubPayload {
            ceremonyVersion: CEREMONY_VERSION,
            operationDomain: self
                .registry
                .OPERATION_DOMAIN()
                .call()
                .await
                .expect("the operation domain"),
            authorizationNonce: B256::from(U256::from(self.proofs)),
            transactionData: holder.abi_encode().into(),
        })
    }

    /// A holder's bind of a proved `payload`, unsent and from nobody yet: disclosing as
    /// `disclose` says, and paying `fee` to [`FEE_RECEIVER`] when it is not
    /// zero.
    pub fn binding(
        &self,
        Handle(platform, handle): Handle,
        payload: Bytes,
        disclose: Disclose,
        fee: U256,
    ) -> TransactionRequest {
        let fee_receiver = if fee.is_zero() {
            Address::ZERO
        } else {
            FEE_RECEIVER
        };
        let (platform, version) = (platform.id(), VERIFIER_VERSION);
        let request = match disclose {
            Disclose::Nothing => self
                .registry
                .bindPrivately(platform, version, payload, fee, fee_receiver)
                .into_transaction_request(),
            Disclose::Text | Disclose::Name => self
                .registry
                .bind(
                    platform,
                    version,
                    payload,
                    handle.into(),
                    disclose == Disclose::Name,
                    fee,
                    fee_receiver,
                )
                .into_transaction_request(),
        };
        request.value(fee)
    }

    /// `holder` binds what `proof` reports; the block the bind landed in.
    pub async fn bind(
        &mut self,
        holder: Address,
        proof: Proof,
        disclose: Disclose,
        fee: U256,
    ) -> u64 {
        let payload = self.prove(holder, proof).await;
        let request = self
            .binding(proof.handle, payload, disclose, fee)
            .from(holder);
        self.send(request).await
    }

    /// `holder` binds what `proof` reports, disclosing nothing and paying
    /// `fee` to the splitter with `referrer` as its referral; the block the
    /// bind landed in.
    pub async fn bind_referred(
        &mut self,
        holder: Address,
        proof: Proof,
        referrer: Handle,
        fee: U256,
    ) -> u64 {
        let request = self.referred(holder, proof, referrer, fee).await;
        self.send(request).await
    }

    /// `holder` binds what `proof` reports, disclosing nothing and paying
    /// `fee` to the splitter with no referral; the block the bind landed in.
    pub async fn bind_unreferred(
        &mut self,
        holder: Address,
        proof: Proof,
        fee: U256,
    ) -> u64 {
        let request = self.with_fee(holder, proof, fee, Bytes::new()).await;
        self.send(request).await
    }

    /// `holder` binds what `proof` reports, disclosing nothing and paying
    /// `fee` to the splitter with `node` on `platform` as its referral, a
    /// node nobody need hold; the block the bind landed in.
    pub async fn bind_naming(
        &mut self,
        holder: Address,
        proof: Proof,
        (platform, node): (KnownPlatform, B256),
        fee: U256,
    ) -> u64 {
        let fee_data = (platform.id(), node).abi_encode_params();
        let request = self.with_fee(holder, proof, fee, fee_data.into()).await;
        self.send(request).await
    }

    /// The same bind, unsent, so several can go in one block.
    pub async fn referred(
        &mut self,
        holder: Address,
        proof: Proof,
        referrer: Handle,
        fee: U256,
    ) -> TransactionRequest {
        let fee_data = (referrer.0.id(), self.node(referrer).await).abi_encode_params();
        self.with_fee(holder, proof, fee, fee_data.into()).await
    }

    /// Multicall3 binds each proof in turn, in one transaction `sender`
    /// sends, and holds every one, as a contract wallet holds its batch's
    /// binds: the stub reports each proof's account just before its bind, and
    /// a proof with a referrer and fee binds through the splitter as
    /// [`Libid::bind_referred`] does. Multicall3 has one address on every
    /// chain and suite, so no test reads activity for it. The block it landed
    /// in.
    pub async fn bind_in_one_transaction(
        &mut self,
        sender: Address,
        binds: &[(Proof, Option<(Handle, U256)>)],
    ) -> u64 {
        let mut calls = Vec::new();
        for &(proof, referral) in binds {
            let request = match referral {
                Some((referrer, fee)) => {
                    self.referred(MULTICALL3_ADDRESS, proof, referrer, fee)
                        .await
                }
                None => {
                    let payload = self.prove(MULTICALL3_ADDRESS, proof).await;
                    self.binding(proof.handle, payload, Disclose::Name, U256::ZERO)
                        .from(MULTICALL3_ADDRESS)
                }
            };
            let Handle(platform, handle) = proof.handle;
            let (_, stub) = self
                .stubs
                .iter()
                .find(|(p, _)| *p == platform)
                .expect("a stub verifies the platform");
            let call =
                |target: Address, value: U256, data: &Bytes| IMulticall3::Call3Value {
                    target,
                    allowFailure: false,
                    value,
                    callData: data.clone(),
                };
            calls.push(call(
                *stub.address(),
                U256::ZERO,
                stub.set(proof.id.into(), handle.into()).calldata(),
            ));
            calls.push(call(
                *stub.address(),
                U256::ZERO,
                stub.setObservedAt(proof.observed_at).calldata(),
            ));
            calls.push(call(
                request
                    .to
                    .and_then(|kind| kind.to().copied())
                    .expect("a bind names its contract"),
                request.value.unwrap_or_default(),
                request.input.input().expect("a bind carries its call"),
            ));
        }
        let value = calls.iter().map(|call| call.value).sum::<U256>();
        let request = TransactionRequest::default()
            .to(MULTICALL3_ADDRESS)
            .with_input(IMulticall3::aggregate3ValueCall { calls }.abi_encode())
            .from(sender)
            .value(value);
        self.send(request).await
    }

    /// A bind of what `proof` reports, disclosing nothing and paying `fee`
    /// to the splitter with `fee_data`, unsent.
    async fn with_fee(
        &mut self,
        holder: Address,
        proof: Proof,
        fee: U256,
        fee_data: Bytes,
    ) -> TransactionRequest {
        let payload = self.prove(holder, proof).await;
        let Handle(platform, handle) = proof.handle;
        self.registry
            .bindWithFeeCall(
                platform.id(),
                VERIFIER_VERSION,
                payload,
                handle.into(),
                false,
                fee,
                *self.splitter.address(),
                fee_data,
            )
            .into_transaction_request()
            .from(holder)
            .value(fee)
    }

    /// A new splitter, wired to the same registry and escrow, takes the
    /// binds from the next block on; the old one stays listed from its own
    /// start. The new one's first block.
    pub async fn replace_splitter(&mut self) -> u64 {
        let provider = self.registry.provider().clone();
        let address = provider
            .deploy_splitter(
                self.owner().await,
                *self.registry.address(),
                *self.escrow.address(),
            )
            .await;
        self.list_next(address).await
    }

    /// A `ReferralSplitterV2` behind its proxy, wired to the same registry and
    /// escrow, replaces the splitter as [`Libid::replace_splitter`] does. The
    /// new one's first block.
    pub async fn replace_splitter_with_v2(&mut self) -> u64 {
        let provider = self.registry.provider().clone();
        let address = provider
            .deploy_splitter_v2(
                self.owner().await,
                *self.registry.address(),
                *self.escrow.address(),
            )
            .await;
        self.list_next(address).await
    }

    /// The splitter's code, wired to the same registry and escrow, runs at
    /// `address` too, which is listed from the next block on, as
    /// [`Libid::replace_splitter`]: a splitter at an address another chain
    /// knows as a plain wallet. The new one's first block. Only the code is
    /// copied, not the storage its constructor set, so the copy has no owner,
    /// treasury, fee or share: a bind through it or an owner call does not
    /// behave as through the original.
    pub async fn replace_splitter_at(&mut self, address: Address) -> u64 {
        let provider = self.registry.provider().clone();
        let code = provider
            .get_code_at(*self.splitter.address())
            .await
            .expect("the splitter's code");
        provider
            .anvil_set_code(address, code)
            .await
            .expect("the splitter's code is set");
        self.list_next(address).await
    }

    /// The splitter at `address` takes the binds from the next block on; the
    /// current one stays listed from its own start. The new one's first
    /// block.
    async fn list_next(&mut self, address: Address) -> u64 {
        let provider = self.registry.provider().clone();
        let from_block = provider.get_block_number().await.expect("the head") + 1;
        self.earlier_splitters.push(Splitter {
            address: *self.splitter.address(),
            from_block: self.splitter_from,
        });
        self.splitter = ReferralSplitter::new(address, provider);
        self.splitter_from = from_block;
        from_block
    }

    /// Lists the splitter binds pay now from `block` instead, as a
    /// deployment that listed it late would.
    pub fn list_splitter_from(&mut self, block: u64) {
        self.splitter_from = block;
    }

    /// The splitter's owner sets what a bind through it pays; the block the
    /// change landed in.
    pub async fn set_bind_fee(&self, fee: U256) -> u64 {
        let request = self.splitter.setFee(fee).into_transaction_request();
        self.send(request).await
    }

    /// The splitter's owner sets the referrer's share; the block the change
    /// landed in.
    pub async fn set_share(&self, share_bps: u16) -> u64 {
        let request = self.splitter.setShare(share_bps).into_transaction_request();
        self.send(request).await
    }

    /// The Proof Verifier's owner points `platform`'s slot at `verifier`;
    /// the block the change landed in.
    pub async fn set_verifier(&self, platform: KnownPlatform, verifier: Address) -> u64 {
        let request =
            CeremonyProofVerifier::new(self.proof_verifier, self.registry.provider())
                .setVerifier(platform.id(), VERIFIER_VERSION, verifier)
                .into_transaction_request();
        self.send(request).await
    }

    /// A new Proof Verifier with `platform`'s slot at `verifier`, and the
    /// registry pointed at it; the block the registry's change landed in.
    pub async fn replace_proof_verifier(
        &mut self,
        platform: KnownPlatform,
        verifier: Address,
    ) -> u64 {
        let provider = self.registry.provider();
        let owner = self.owner().await;
        self.proof_verifier = deploy_behind_proxy(
            provider,
            &ARTIFACTS,
            "CeremonyProofVerifier",
            &CeremonyProofVerifier::initializeCall { owner_: owner },
            None,
        )
        .await
        .expect("deploy a Proof Verifier");
        self.set_verifier(platform, verifier).await;
        let request = self
            .registry
            .setProofVerifier(self.proof_verifier)
            .into_transaction_request();
        self.send(request).await
    }

    /// The registry's owner.
    async fn owner(&self) -> Address {
        self.registry
            .owner()
            .call()
            .await
            .expect("the registry's owner")
    }

    /// `holder` becomes a wallet that refuses every payment, as a contract
    /// wallet that reverts on receipt does.
    pub async fn refuse_payments(&self, holder: Address) {
        self.registry
            .provider()
            .anvil_set_code(holder, REFUSES.into())
            .await
            .expect("the code is set");
    }

    /// The chain's coin `address` holds.
    pub async fn balance(&self, address: Address) -> U256 {
        self.registry
            .provider()
            .get_balance(address)
            .await
            .expect("a balance")
    }

    /// `holder` withdraws its name.
    pub async fn unpublish(&self, holder: Address) {
        let request = self.registry.unpublish().into_transaction_request();
        self.send(request.from(holder)).await;
    }

    /// `payer` sends `amount` of the chain's coin to a handle by its node,
    /// which only `payer` may refund, from its refund date, while it waits;
    /// the block it landed in.
    pub async fn deposit(&self, payer: Address, handle: Handle, amount: u64) -> u64 {
        let node = self.node(handle).await;
        let amount = U256::from(amount);
        let request = self
            .escrow
            .deposit(handle.0.id(), node, self.native, amount)
            .into_transaction_request();
        self.send(request.from(payer).value(amount)).await
    }

    /// The same, naming the handle's text on chain.
    pub async fn deposit_to_handle(
        &self,
        payer: Address,
        Handle(platform, handle): Handle,
        amount: u64,
    ) -> u64 {
        let amount = U256::from(amount);
        let request = self
            .escrow
            .depositToHandle(platform.id(), handle.into(), self.native, amount)
            .into_transaction_request();
        self.send(request.from(payer).value(amount)).await
    }

    /// A second token for the escrow: an ERC-20 anybody mints and moves.
    pub async fn deploy_token(&self) -> Address {
        let code: Bytes = TEST_TOKEN.trim().parse().expect("the token's bytecode");
        self.registry
            .provider()
            .mined(TransactionRequest::default().with_deploy_code(code))
            .await
            .contract_address
            .expect("the token is deployed")
    }

    /// `payer` mints `amount` of `token` and sends it to a handle by its
    /// node; the block the deposit landed in.
    pub async fn deposit_token(
        &self,
        payer: Address,
        handle: Handle,
        token: Address,
        amount: u64,
    ) -> u64 {
        let node = self.node(handle).await;
        let amount = U256::from(amount);
        let mint = TransactionRequest::default()
            .to(token)
            .with_input(token::mintCall { to: payer, amount }.abi_encode());
        self.send(mint.from(payer)).await;
        let request = self
            .escrow
            .deposit(handle.0.id(), node, token, amount)
            .into_transaction_request();
        self.send(request.from(payer)).await
    }

    /// `holder` takes what waits for its handle.
    pub async fn claim(&self, holder: Address, handle: Handle) {
        self.claim_to(holder, handle, holder).await
    }

    /// `holder` claims what waits for its handle, paid to `recipient`.
    pub async fn claim_to(&self, holder: Address, handle: Handle, recipient: Address) {
        let node = self.node(handle).await;
        let request = self
            .escrow
            .claim(node, vec![self.native], recipient)
            .into_transaction_request();
        self.send(request.from(holder)).await;
    }

    /// `payer` takes back what it put towards a handle, once its refund date
    /// has come.
    pub async fn refund(&self, payer: Address, handle: Handle) {
        let node = self.node(handle).await;
        let request = self
            .escrow
            .refund(node, self.native, payer)
            .into_transaction_request();
        self.send(request.from(payer)).await;
    }

    /// The node the registry files a handle under.
    pub async fn node(&self, Handle(platform, handle): Handle) -> B256 {
        self.registry
            .handleNodeOf(platform.id(), handle.into())
            .call()
            .await
            .expect("the handle's node")
    }

    /// What the escrow holds for a handle.
    pub async fn escrowed(&self, handle: Handle) -> U256 {
        self.escrow
            .escrowed(self.node(handle).await, self.native)
            .call()
            .await
            .expect("escrowed")
    }

    /// What `payer` has booked against a handle, and when `refund` opens for
    /// it.
    pub async fn contribution(&self, handle: Handle, payer: Address) -> (U256, u64) {
        let booked = self
            .escrow
            .contribution(self.node(handle).await, self.native, payer)
            .call()
            .await
            .expect("contribution");
        (booked.amount, booked.refundableAt)
    }

    /// Move anvil's clock past every refund date set so far.
    pub async fn pass_refund_grace(&self) {
        let grace = self.escrow.REFUND_GRACE().call().await.expect("the grace");
        self.registry
            .provider()
            .anvil_increase_time(grace.to::<u64>())
            .await
            .expect("the clock moves");
    }

    /// Send `request`; the block it landed in.
    async fn send(&self, request: TransactionRequest) -> u64 {
        self.registry.provider().block_of(request).await
    }
}

/// `contracts/TestToken.sol` built by `forge build` with solc 0.8.28: its
/// `bytecode.object`.
const TEST_TOKEN: &str = include_str!("../contracts/TestToken.bin");

mod token {
    alloy::sol! {
        /// Credits `amount` to `to`; anybody may call it.
        function mint(address to, uint256 amount) external;
    }
}

/// What a suite sends to its chain.
pub trait Transacts {
    /// Send a transaction and wait for its block; a revert fails the test.
    fn mined(
        &self,
        request: TransactionRequest,
    ) -> impl Future<Output = TransactionReceipt> + Send;

    /// A registry behind its proxy, owned by `owner`.
    fn deploy_registry(&self, owner: Address) -> impl Future<Output = Address> + Send;

    /// An escrow behind its proxy, owned by `owner` and resolving holders
    /// through `registry`.
    fn deploy_escrow(
        &self,
        owner: Address,
        registry: Address,
    ) -> impl Future<Output = Address> + Send;

    /// A splitter owned by `owner`, taking `registry`'s referred fees and
    /// paying shares through `escrow`.
    fn deploy_splitter(
        &self,
        owner: Address,
        registry: Address,
        escrow: Address,
    ) -> impl Future<Output = Address> + Send;

    /// A `ReferralSplitterV2` behind its proxy, initialised as
    /// [`Transacts::deploy_splitter`] constructs the first splitter.
    fn deploy_splitter_v2(
        &self,
        owner: Address,
        registry: Address,
        escrow: Address,
    ) -> impl Future<Output = Address> + Send;

    /// Send a transaction; the block it landed in.
    fn block_of(&self, request: TransactionRequest) -> impl Future<Output = u64> + Send;

    /// Multicall3 at its address on every chain, which anvil does not
    /// predeploy: alloy's copy deployed, and its code put there.
    fn install_multicall3(&self) -> impl Future<Output = ()> + Send;
}

impl Transacts for DynProvider {
    async fn deploy_registry(&self, owner: Address) -> Address {
        deploy_behind_proxy(
            self,
            &ARTIFACTS,
            "IdentityRegistry",
            &IdentityRegistry::initializeCall { owner_: owner },
            None,
        )
        .await
        .expect("deploy the registry")
    }

    async fn deploy_escrow(&self, owner: Address, registry: Address) -> Address {
        deploy_behind_proxy(
            self,
            &ARTIFACTS,
            "HandleEscrow",
            &HandleEscrow::initializeCall {
                owner_: owner,
                registry_: registry,
            },
            None,
        )
        .await
        .expect("deploy the escrow")
    }

    async fn deploy_splitter(
        &self,
        owner: Address,
        registry: Address,
        escrow: Address,
    ) -> Address {
        let arguments = ReferralSplitter::constructorCall {
            registry,
            escrow,
            owner_: owner,
            treasury_: TREASURY,
            shareBps_: SHARE_BPS,
            fee_: U256::from(BIND_FEE),
        }
        .abi_encode();
        let bytecode = ARTIFACTS
            .bytecode("ReferralSplitter")
            .expect("the splitter's bytecode");
        deploy_with_ctor(self, &bytecode, &arguments, "ReferralSplitter", None)
            .await
            .expect("deploy the splitter")
    }

    async fn deploy_splitter_v2(
        &self,
        owner: Address,
        registry: Address,
        escrow: Address,
    ) -> Address {
        let implementation = deploy_with_ctor(
            self,
            &ARTIFACTS
                .bytecode("ReferralSplitterV2")
                .expect("the V2 splitter's bytecode"),
            &ReferralSplitterV2::constructorCall { registry, escrow }.abi_encode(),
            "ReferralSplitterV2 (impl)",
            None,
        )
        .await
        .expect("deploy the V2 splitter");
        let initialize = ReferralSplitterV2::initializeCall {
            owner_: owner,
            treasury_: TREASURY,
            shareBps_: SHARE_BPS,
            fee_: U256::from(BIND_FEE),
        };
        deploy_proxy(
            self,
            &ARTIFACTS
                .bytecode("ERC1967Proxy")
                .expect("the proxy's bytecode"),
            implementation,
            initialize.abi_encode().into(),
            "ReferralSplitterV2",
            None,
        )
        .await
        .expect("deploy the V2 splitter's proxy")
    }

    async fn block_of(&self, request: TransactionRequest) -> u64 {
        self.mined(request)
            .await
            .block_number
            .expect("a mined transaction")
    }

    async fn install_multicall3(&self) {
        let deploy =
            TransactionRequest::default().with_deploy_code(IMulticall3::BYTECODE.clone());
        let deployed = self
            .mined(deploy)
            .await
            .contract_address
            .expect("Multicall3 is deployed");
        let code = self.get_code_at(deployed).await.expect("Multicall3's code");
        self.anvil_set_code(MULTICALL3_ADDRESS, code)
            .await
            .expect("Multicall3 is at its address");
    }

    async fn mined(&self, request: TransactionRequest) -> TransactionReceipt {
        let receipt = self
            .send_transaction(request)
            .await
            .expect("the transaction is accepted")
            .get_receipt()
            .await
            .expect("the transaction is mined");
        assert!(receipt.status(), "reverted: {receipt:?}");
        receipt
    }
}
