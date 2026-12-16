//! The chain id of every chain a test suite of the workspace writes under.
//!
//! Suites share one test database and clear or forget a chain's rows by its
//! id, so two suites under one id break each other when they run together.
//! Each id is a variant of [`ChainId`]: the compiler refuses two variants with
//! one value.

/// A chain a test writes under, named by its suite and its test or constant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u64)]
pub enum ChainId {
    /// Limits chain.
    LimitsChain = 31281,
    /// Read model chain.
    ReadModelChain = 31337,
    /// Read model other chain.
    ReadModelOtherChain = 31338,
    /// Gateway chain.
    GatewayChain = 31341,
    /// Gateway other.
    GatewayOther = 31342,
    /// End to end chain.
    EndToEndChain = 31343,
    /// Stats chain.
    StatsChain = 31351,
    /// Stats other chain.
    StatsOtherChain = 31352,
    /// Stats prices chain.
    StatsPricesChain = 31353,
    /// Migrations upgraded chain.
    MigrationsUpgradedChain = 31390,
    /// Escrow and history chain.
    EscrowAndHistoryChain = 31401,
    /// Escrow and history beside chain.
    EscrowAndHistoryBesideChain = 31402,
    /// Stale chain.
    StaleChain = 31411,
    /// Final view chain.
    FinalViewChain = 31412,
    /// Final view other chain.
    FinalViewOtherChain = 31413,
    /// Referral chain.
    ReferralChain = 31501,
    /// Referral other chain.
    ReferralOtherChain = 31502,
    /// Referrals chain.
    ReferralsChain = 31601,
    /// Referrals other chain.
    ReferralsOtherChain = 31602,
    /// Campaign chain.
    CampaignChain = 31701,
    /// Campaign log chain.
    CampaignLogChain = 31702,
    /// Balances chain.
    BalancesChain = 31801,
    /// Balances uncovered.
    BalancesUncovered = 31802,
    /// Balances log chain.
    BalancesLogChain = 31803,
    /// Stats store an account bound on two chains is one2.
    StatsStoreAnAccountBoundOnTwoChainsIsOneSecond = 31901,
    /// Stats store an account bound on two chains is one.
    StatsStoreAnAccountBoundOnTwoChainsIsOne = 31902,
    /// Anvil chain.
    AnvilChain = 43117,
    /// Hashed identities chain.
    HashedIdentitiesChain = 43118,
    /// Anvil referrals seeded chain.
    AnvilReferralsSeededChain = 43119,
    /// Indexer loop an indexer whose chain was taken stops.
    IndexerLoopAnIndexerWhoseChainWasTakenStops = 43127,
    /// Stop an indexer waiting for the lease stops on sigterm.
    StopAnIndexerWaitingForTheLeaseStopsOnSigterm = 43129,
    /// Stop an indexing indexer stops on sigterm and frees the chain.
    StopAnIndexingIndexerStopsOnSigtermAndFreesTheChain = 43130,
    /// Indexer loop logs without block times take their blocks time.
    IndexerLoopLogsWithoutBlockTimesTakeTheirBlocksTime = 43131,
    /// Indexer loop a catch up reads the protocol values once at its target.
    IndexerLoopACatchUpReadsTheProtocolValuesOnceAtItsTarget = 43132,
    /// Indexer loop a window asks once per max log addresses contracts.
    IndexerLoopAWindowAsksOncePerMaxLogAddressesContracts = 43133,
    /// Indexer loop a deaf endpoint is left and the next session catches up.
    IndexerLoopADeafEndpointIsLeftAndTheNextSessionCatchesUp = 43141,
    /// Anvil referrals chain a.
    AnvilReferralsChainA = 43145,
    /// Anvil referrals chain b.
    AnvilReferralsChainB = 43146,
    /// Anvil referrals replaced chain.
    AnvilReferralsReplacedChain = 43147,
    /// Anvil referrals wallet chain.
    AnvilReferralsWalletChain = 43148,
    /// Anvil referrals splitter chain.
    AnvilReferralsSplitterChain = 43149,
    /// Anvil protocol chain.
    AnvilProtocolChain = 43150,
    /// Indexer loop an idle chain is polled once an interval without logs.
    IndexerLoopAnIdleChainIsPolledOnceAnIntervalWithoutLogs = 43151,
    /// Indexer loop a refusing endpoint is retried once an interval.
    IndexerLoopARefusingEndpointIsRetriedOnceAnInterval = 43152,
    /// Anvil referrals v2 chain.
    AnvilReferralsV2Chain = 43153,
    /// Stop a start refused for a taken name keeps the chain.
    StopAStartRefusedForATakenNameKeepsTheChain = 43161,
    /// Stop a start refused for a taken name keeps the chain2.
    StopAStartRefusedForATakenNameKeepsTheChainTaker = 43162,
    /// Anvil protocol unread chain.
    AnvilProtocolUnreadChain = 43165,
    /// Anvil protocol a reorg that removes a change serves the replacing chain.
    AnvilProtocolAReorgThatRemovesAChangeServesTheReplacingChain = 43166,
    /// Anvil referrals waived chain.
    AnvilReferralsWaivedChain = 43170,
    /// Indexer loop a head older than the report lets the report expire.
    IndexerLoopAHeadOlderThanTheReportLetsTheReportExpire = 43171,
    /// Anvil reorg bind chain.
    AnvilReorgBindChain = 43175,
    /// Anvil reorg escrow chain.
    AnvilReorgEscrowChain = 43176,
    /// Anvil reorg referral chain.
    AnvilReorgReferralChain = 43177,
    /// Anvil reorg deep chain.
    AnvilReorgDeepChain = 43178,
    /// Anvil reorg race chain.
    AnvilReorgRaceChain = 43179,
    /// Anvil reorg lag chain.
    AnvilReorgLagChain = 43180,
    /// Anvil reorg lost chain.
    AnvilReorgLostChain = 43181,
    /// Anvil reorg text chain.
    AnvilReorgTextChain = 43182,
    /// Logs an answered call writes none of the endpoint at any level.
    LogsAnAnsweredCallWritesNoneOfTheEndpointAtAnyLevel = 43183,
    /// Anvil reorg hidden chain.
    AnvilReorgHiddenChain = 43184,
    /// Anvil reorg short chain.
    AnvilReorgShortChain = 43185,
    /// Anvil reorg gap chain.
    AnvilReorgGapChain = 43186,
    /// Anvil referrals zero node chain.
    AnvilReferralsZeroNodeChain = 43187,
    /// Anvil reorg restart chain.
    AnvilReorgRestartChain = 43188,
    /// Anvil reorg upgraded chain.
    AnvilReorgUpgradedChain = 43189,
    /// Anvil reorg unvouched chain.
    AnvilReorgUnvouchedChain = 43190,
    /// Indexer loop the count rule commits and calls final at the confirmation depth.
    IndexerLoopTheCountRuleCommitsAndCallsFinalAtTheConfirmationDepth = 43191,
    /// Indexer loop the finalized rule sets the final block and commits at the confirmation depth.
    IndexerLoopTheFinalizedRuleSetsTheFinalBlockAndCommitsAtTheConfirmationDepth = 43192,
    /// Indexer loop a tagged block older than its limit lets the report expire.
    IndexerLoopATaggedBlockOlderThanItsLimitLetsTheReportExpire = 43193,
    /// Anvil reorg behind chain.
    AnvilReorgBehindChain = 43194,
    /// Anvil reorg counted chain.
    AnvilReorgCountedChain = 43195,
    /// Campaign worked.
    CampaignWorked = 43201,
    /// Campaign self pay.
    CampaignSelfPay = 43202,
    /// Campaign refunded.
    CampaignRefunded = 43203,
    /// Campaign rebound.
    CampaignRebound = 43204,
    /// Campaign referrer moves.
    CampaignReferrerMoves = 43205,
    /// Campaign three ways.
    CampaignThreeWays = 43206,
    /// Campaign held share.
    CampaignHeldShare = 43207,
    /// Campaign across a.
    CampaignAcrossA = 43208,
    /// Campaign across b.
    CampaignAcrossB = 43209,
    /// Campaign payments.
    CampaignPayments = 43210,
    /// Campaign edges.
    CampaignEdges = 43211,
    /// Campaign new people.
    CampaignNewPeople = 43212,
    /// Campaign same second.
    CampaignSameSecond = 43213,
    /// Campaign renamed.
    CampaignRenamed = 43214,
    /// Campaign two binds.
    CampaignTwoBinds = 43215,
    /// Campaign reach at.
    CampaignReachAt = 43216,
    /// Campaign taken.
    CampaignTaken = 43217,
    /// Campaign back.
    CampaignBack = 43218,
    /// Campaign same second retire.
    CampaignSameSecondRetire = 43219,
    /// Campaign two tokens.
    CampaignTwoTokens = 43220,
    /// Campaign reach a.
    CampaignReachA = 43221,
    /// Campaign reach b.
    CampaignReachB = 43222,
    /// Indexer loop a final read during a poll answers from the last commit.
    IndexerLoopAFinalReadDuringAPollAnswersFromTheLastCommit = 43223,
    /// Indexer loop a final read after a failed window answers from the last commit.
    IndexerLoopAFinalReadAfterAFailedWindowAnswersFromTheLastCommit = 43224,
    /// Indexer loop a final read during a catch up withholds the chain.
    IndexerLoopAFinalReadDuringACatchUpWithholdsTheChain = 43225,
    /// Indexer loop a restart whose windows fail answers final reads.
    IndexerLoopARestartWhoseWindowsFailAnswersFinalReads = 43226,
    /// Indexer loop a restart on a replaced cursor block withholds the chain.
    IndexerLoopARestartOnAReplacedCursorBlockWithholdsTheChain = 43227,
    /// Campaign wallet here.
    CampaignWalletHere = 43228,
    /// Campaign splitter there.
    CampaignSplitterThere = 43229,
    /// Campaign referred a.
    CampaignReferredA = 43230,
    /// Indexer loop a lagging endpoint leaves the final block where it was.
    IndexerLoopALaggingEndpointLeavesTheFinalBlockWhereItWas = 43231,
    /// Indexer loop a rollback below a former process s final block stays withheld.
    IndexerLoopARollbackBelowAFormerProcessSFinalBlockStaysWithheld = 43232,
    /// Indexer loop a window under a lagging tag leaves the final block where it was.
    IndexerLoopAWindowUnderALaggingTagLeavesTheFinalBlockWhereItWas = 43233,
    /// Indexer loop a reorg that needs a replay withdraws the final block.
    IndexerLoopAReorgThatNeedsAReplayWithdrawsTheFinalBlock = 43234,
    /// Indexer loop a rollback below the final block clears it.
    IndexerLoopARollbackBelowTheFinalBlockClearsIt = 43235,
    /// Indexer loop a lagging poll after a replay stop stores no final block.
    IndexerLoopALaggingPollAfterAReplayStopStoresNoFinalBlock = 43236,
    /// Indexer loop a failed withdrawal is retried by a lagging poll.
    IndexerLoopAFailedWithdrawalIsRetriedByALaggingPoll = 43237,
    /// Indexer loop a rollback inside a catch up ends the poll.
    IndexerLoopARollbackInsideACatchUpEndsThePoll = 43238,
    /// Indexer loop a shorter fork below the final block withdraws it.
    IndexerLoopAShorterForkBelowTheFinalBlockWithdrawsIt = 43239,
    /// Indexer loop a shorter fork past a tagged final block withdraws it.
    IndexerLoopAShorterForkPastATaggedFinalBlockWithdrawsIt = 43240,
    /// Anvil referrals added chain.
    AnvilReferralsAddedChain = 43241,
    /// Anvil referrals resumed chain.
    AnvilReferralsResumedChain = 43242,
    /// Anvil referrals replayed chain.
    AnvilReferralsReplayedChain = 43243,
    /// Anvil referrals slow chain.
    AnvilReferralsSlowChain = 43244,
    /// Anvil referrals cancelled chain.
    AnvilReferralsCancelledChain = 43245,
    /// Anvil referrals started chain.
    AnvilReferralsStartedChain = 43246,
    /// Anvil referrals lagging chain.
    AnvilReferralsLaggingChain = 43247,
    /// Campaign batched a.
    CampaignBatchedA = 43248,
    /// Campaign batched b.
    CampaignBatchedB = 43249,
    /// Campaign referred b.
    CampaignReferredB = 43250,
    /// Campaign self invite.
    CampaignSelfInvite = 43251,
    /// Anvil referrals chain.
    AnvilReferralsChain = 43300,
    /// Anvil reorg split chain.
    AnvilReorgSplitChain = 43301,
    /// Indexer loop a failed window names an endpoint with userinfo by its setting.
    IndexerLoopAFailedWindowNamesAnEndpointWithUserinfoByItsSetting = 43304,
    /// Indexer loop a window aborted in its fold is retried and counts once.
    IndexerLoopAWindowAbortedInItsFoldIsRetriedAndCountsOnce = 43305,
}

impl ChainId {
    /// The id, as a node and the indexer take it.
    pub const fn id(self) -> u64 {
        self as u64
    }

    /// The id, as the database keys a chain's rows.
    pub const fn row(self) -> i64 {
        self as i64
    }
}
