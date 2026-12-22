//! What a chain's contracts answer about binding and paying on it: the
//! registry's domain and Proof Verifier, the splitter's fee and share, the
//! escrow's source fee recipient, and per platform its verifier, its price,
//! its proof lifetime, the Notary Service it pays and its source fee. Each
//! value is read from the contract that owns it, all at one block, and read
//! again whenever a watched contract logs an event that can change one. The
//! index copies no formula: a price is the contract's own answer.

use std::marker::PhantomData;

use alloy::{
    eips::BlockId,
    primitives::{
        Address,
        Bytes,
        B256,
        U256,
    },
    providers::{
        bindings::IMulticall3,
        Provider,
        MULTICALL3_ADDRESS,
    },
    rpc::types::{
        Log,
        TransactionRequest,
    },
    sol_types::{
        SolCall,
        SolEvent,
    },
    transports::TransportError,
};
use libid_contracts::bindings::{
    ceremony::{
        CeremonyProofVerifier,
        GooglePlatformVerifier,
        NotaryService,
        PlatformVerifierBase,
    },
    escrow::HandleEscrow,
    identity::IdentityRegistry,
    referral::ReferralSplitter,
};
use serde::{
    Deserialize,
    Serialize,
};
use serde_with::{
    serde_as,
    VecSkipError,
};

use crate::{
    chain::Contracts,
    nodes::KnownPlatform,
};

/// The Proof Verifier slot a bind routes through: the one handles.link
/// binds with, and the one each platform's values are read for.
pub const VERIFIER_VERSION: u16 = 1;

/// Every event after which some value of a [`Protocol`] may differ: the
/// splitter's fee and share, a Notary Service's fee and trusted keys, a
/// verifier slot, a verifier's trust roots and key list, the registry's
/// Proof Verifier, the escrow's source fees and their recipient, and a new
/// implementation behind any proxy.
const CHANGES: [B256; 11] = [
    ReferralSplitter::FeeSet::SIGNATURE_HASH,
    ReferralSplitter::ShareSet::SIGNATURE_HASH,
    NotaryService::FeeChanged::SIGNATURE_HASH,
    NotaryService::NotaryTrustChanged::SIGNATURE_HASH,
    CeremonyProofVerifier::VerifierConfigured::SIGNATURE_HASH,
    PlatformVerifierBase::TrustRootsChanged::SIGNATURE_HASH,
    GooglePlatformVerifier::JwtRootsChanged::SIGNATURE_HASH,
    IdentityRegistry::ProofVerifierConfigured::SIGNATURE_HASH,
    IdentityRegistry::Upgraded::SIGNATURE_HASH,
    HandleEscrow::SourceFeeSet::SIGNATURE_HASH,
    HandleEscrow::SourceFeeRecipientSet::SIGNATURE_HASH,
];

/// A chain's protocol values, as its contracts answered them at `block`.
/// A value whose view reverted, or whose contract is not configured, is
/// `None`: the index reports what the chain says and guesses nothing.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Protocol {
    /// The block every value was read at.
    pub block: u64,
    /// The registry's `OPERATION_DOMAIN`, which every authorization digest
    /// binds.
    pub operation_domain: Option<B256>,
    /// The registry's `nodeKeyed()`.
    pub node_keyed: Option<bool>,
    /// The registry's `proofVerifier()`, unset as the zero address.
    pub proof_verifier: Option<Address>,
    /// The splitter's `fee()`: what a bind through it pays, but a fee a
    /// `ReferralSplitterV2` waives, which pays one wei.
    pub bind_fee: Option<U256>,
    /// The splitter's `shareBps()`: the referrer's part of that fee.
    pub share_bps: Option<u16>,
    /// The escrow's `sourceFeeRecipient()`, unset as the zero address.
    pub source_fee_recipient: Option<Address>,
    /// One entry per platform this build knows, in [`KnownPlatform::ALL`]'s
    /// order.
    pub platforms: Vec<PlatformState>,
}

/// One platform's values at the snapshot's block.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformState {
    /// The platform.
    pub platform: KnownPlatform,
    /// The registry's `acceptsBindings(platformId)`.
    pub accepts_bindings: Option<bool>,
    /// The Proof Verifier's `verifierOf(platformId, 1)`, unset as the zero
    /// address.
    pub verifier: Option<Address>,
    /// The registry's `quoteBind(platformId, 1)`: what the proof costs, the
    /// Notary Fees it forwards.
    pub quote: Option<U256>,
    /// The first value of the verifier's `protocolParameters()`, in seconds.
    pub proof_lifetime: Option<u64>,
    /// The verifier's `notaryService()`. The signed-token platforms hold
    /// none.
    pub notary_service: Option<Address>,
    /// That Notary Service's `fee()`, per attestation.
    pub notary_fee: Option<U256>,
    /// The verifier's `jwtRoots()`, on the signed-token platforms.
    pub jwt_roots: Option<Address>,
    /// The escrow's `sourceFee(platformId)`: what a deposit whose source is
    /// on this platform pays on top of its amount, 0 for none.
    pub source_fee: Option<U256>,
}

/// The platforms as a chain's row stores them. An entry this build cannot
/// read, such as one a later release wrote for a platform this build does
/// not know, is skipped, so the row still reads.
#[serde_as]
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct StoredPlatforms(#[serde_as(as = "VecSkipError<_>")] pub Vec<PlatformState>);

impl Protocol {
    /// Whether `log` may change a value a snapshot holds. Matched by topic
    /// alone: the filter admits only the watched contracts, and no two of
    /// these events share a signature.
    pub fn changed_by(log: &Log) -> bool {
        log.topic0().is_some_and(|topic| CHANGES.contains(topic))
    }

    /// The contracts beside [`Contracts`] whose events can change a value:
    /// the Proof Verifier, each platform's verifier, the Notary Services and
    /// the JWT root lists they name. Each address once.
    pub fn watched(&self) -> Vec<Address> {
        let mut watched: Vec<Address> = self
            .proof_verifier
            .into_iter()
            .chain(self.platforms.iter().flat_map(|platform| {
                [
                    platform.verifier,
                    platform.notary_service,
                    platform.jwt_roots,
                ]
                .into_iter()
                .flatten()
            }))
            .collect();
        watched.sort_unstable();
        watched.dedup();
        watched
    }

    /// Read every value at `block`, in four Multicall3 calls: each round
    /// names the contracts the one before it answered.
    pub async fn read(
        provider: &impl Provider,
        contracts: &Contracts,
        block: u64,
    ) -> Result<Self, TransportError> {
        let at = BlockId::number(block);
        let registry = contracts.registry;
        let ids: Vec<B256> = KnownPlatform::ALL.iter().map(|p| p.id()).collect();

        let mut chain = Batch::default();
        let domain = chain.add(registry, IdentityRegistry::OPERATION_DOMAINCall {});
        let keyed = chain.add(registry, IdentityRegistry::nodeKeyedCall {});
        let verifier = chain.add(registry, IdentityRegistry::proofVerifierCall {});
        let splitter = contracts.referral_splitters.at(block).map(|splitter| {
            (
                chain.add(splitter, ReferralSplitter::feeCall {}),
                chain.add(splitter, ReferralSplitter::shareBpsCall {}),
            )
        });
        let recipient = contracts
            .escrow
            .map(|escrow| chain.add(escrow, HandleEscrow::sourceFeeRecipientCall {}));
        let per_platform: Vec<_> = ids
            .iter()
            .map(|&id| {
                (
                    chain.add(
                        registry,
                        IdentityRegistry::acceptsBindingsCall { platformId: id },
                    ),
                    chain.add(
                        registry,
                        IdentityRegistry::quoteBindCall {
                            platformId: id,
                            verifierVersion: VERIFIER_VERSION,
                        },
                    ),
                    contracts.escrow.map(|escrow| {
                        chain.add(escrow, HandleEscrow::sourceFeeCall { platform: id })
                    }),
                )
            })
            .collect();
        let chain = chain.run(provider, at).await?;
        let proof_verifier = chain.get(verifier).filter(|a| !a.is_zero());

        let mut slots = Batch::default();
        let slot: Vec<_> = proof_verifier
            .map(|pv| {
                ids.iter()
                    .map(|&id| {
                        slots.add(
                            pv,
                            CeremonyProofVerifier::verifierOfCall {
                                platformId: id,
                                verifierVersion: VERIFIER_VERSION,
                            },
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        let slots = slots.run(provider, at).await?;
        let verifiers: Vec<Option<Address>> = (0..ids.len())
            .map(|i| {
                slot.get(i)
                    .and_then(|&s| slots.get(s))
                    .filter(|a| !a.is_zero())
            })
            .collect();

        let mut roots = Batch::default();
        let asked: Vec<_> = verifiers
            .iter()
            .map(|verifier| {
                verifier.map(|v| {
                    (
                        roots.add(v, PlatformVerifierBase::notaryServiceCall {}),
                        roots.add(v, PlatformVerifierBase::protocolParametersCall {}),
                        roots.add(v, GooglePlatformVerifier::jwtRootsCall {}),
                    )
                })
            })
            .collect();
        let roots = roots.run(provider, at).await?;
        let answered: Vec<_> = asked
            .iter()
            .map(|asked| {
                asked.map(|(notary, parameters, jwt)| {
                    (
                        roots.get(notary).filter(|a| !a.is_zero()),
                        roots.get(parameters).map(|p| p.proofLifetime),
                        roots.get(jwt).filter(|a| !a.is_zero()),
                    )
                })
            })
            .collect();

        let mut fees = Batch::default();
        let fee: Vec<_> = answered
            .iter()
            .map(|answered| {
                answered
                    .and_then(|(notary, _, _)| notary)
                    .map(|notary| fees.add(notary, NotaryService::feeCall {}))
            })
            .collect();
        let fees = fees.run(provider, at).await?;

        let platforms = KnownPlatform::ALL
            .iter()
            .enumerate()
            .map(|(i, &platform)| {
                let (accepts, quote, source_fee) = per_platform[i];
                let (notary_service, proof_lifetime, jwt_roots) =
                    answered[i].unwrap_or_default();
                PlatformState {
                    platform,
                    accepts_bindings: chain.get(accepts),
                    verifier: verifiers[i],
                    quote: chain.get(quote),
                    proof_lifetime,
                    notary_service,
                    notary_fee: fee[i].and_then(|f| fees.get(f)),
                    jwt_roots,
                    source_fee: source_fee.and_then(|fee| chain.get(fee)),
                }
            })
            .collect();
        Ok(Self {
            block,
            operation_domain: chain.get(domain),
            node_keyed: chain.get(keyed),
            proof_verifier,
            bind_fee: splitter.and_then(|(fee, _)| chain.get(fee)),
            share_bps: splitter.and_then(|(_, share)| chain.get(share)),
            source_fee_recipient: recipient
                .and_then(|recipient| chain.get(recipient))
                .filter(|a| !a.is_zero()),
            platforms,
        })
    }
}

/// Views gathered for one Multicall3 `aggregate3`, each allowed to revert.
#[derive(Default)]
struct Batch {
    calls: Vec<IMulticall3::Call3>,
}

/// Where one view's answer lands in its batch, and how it decodes.
struct Asked<C> {
    index: usize,
    call: PhantomData<fn() -> C>,
}

impl<C> Clone for Asked<C> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<C> Copy for Asked<C> {}

/// A batch's answers, by the order the views were added.
struct Answers {
    results: Vec<IMulticall3::Result>,
}

impl Batch {
    /// Ask `target` for `call`.
    fn add<C: SolCall>(&mut self, target: Address, call: C) -> Asked<C> {
        self.calls.push(IMulticall3::Call3 {
            target,
            allowFailure: true,
            callData: call.abi_encode().into(),
        });
        Asked {
            index: self.calls.len() - 1,
            call: PhantomData,
        }
    }

    /// Run every view at `at` in one `eth_call`; an empty batch costs none.
    async fn run(
        self,
        provider: &impl Provider,
        at: BlockId,
    ) -> Result<Answers, TransportError> {
        if self.calls.is_empty() {
            return Ok(Answers {
                results: Vec::new(),
            });
        }
        let input: Bytes = IMulticall3::aggregate3Call { calls: self.calls }
            .abi_encode()
            .into();
        let request = TransactionRequest::default()
            .to(MULTICALL3_ADDRESS)
            .input(input.into());
        let answer = provider.call(request).block(at).await?;
        let results =
            IMulticall3::aggregate3Call::abi_decode_returns(&answer).map_err(|e| {
                TransportError::local_usage_str(&format!(
                    "Multicall3 answered no aggregate3: {e}"
                ))
            })?;
        Ok(Answers { results })
    }
}

impl Answers {
    /// The view's answer, or `None` when it reverted or answered something
    /// else than its type.
    fn get<C: SolCall>(&self, asked: Asked<C>) -> Option<C::Return> {
        let result = self.results.get(asked.index)?;
        if !result.success {
            return None;
        }
        C::abi_decode_returns(&result.returnData).ok()
    }
}
