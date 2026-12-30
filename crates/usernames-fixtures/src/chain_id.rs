//! The chain id of every chain a test suite of the workspace writes under.
//!
//! Suites share one test database and clear or forget a chain's rows by its
//! id, so two suites under one id break each other when they run together.
//! Each id is a variant of [`ChainId`]: the compiler refuses two variants with
//! one value. Chain 0, the stats' key for every chain together, is the
//! one id outside it: production writes it beside each chain.

/// A chain a test writes under, named by its suite and its test or constant.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u64)]
pub enum ChainId {
    /// Ethereum mainnet, which the gateway suite clears as a chain it may
    /// serve.
    EthereumMainnet = 1,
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
    /// Migrations upgraded chain, which the fixtures
    /// `tests/fixtures/v0_17_1_index.sql` and
    /// `tests/fixtures/v0_17_1_splitter_fees.sql` hold.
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
    /// Stats store's two-chain account test: the chain written twice, with
    /// the X account and with the GitHub account.
    StatsStoreBothAccountsChain = 31901,
    /// Stats store's two-chain account test: the chain that binds the X
    /// account again.
    StatsStoreXAccountAgainChain = 31902,
    /// Plans: the chain every probe names, holding the volume.
    PlansProbedChain = 31911,
    /// Plans: the second of the five chains the volume spreads over.
    PlansSecondChain = 31912,
    /// Plans: the third of the five chains.
    PlansThirdChain = 31913,
    /// Plans: the fourth of the five chains.
    PlansFourthChain = 31914,
    /// Plans: the fifth of the five chains.
    PlansFifthChain = 31915,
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
    /// Indexer loop an unknown escrow topic stops the index before it.
    IndexerLoopAnUnknownEscrowTopicStopsTheIndexBeforeIt = 43142,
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
    /// Stop's taken-name test: the chain that holds the writer name the
    /// refused start asks for.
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
    /// Anvil source chain.
    AnvilSourceChain = 43196,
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
    /// Indexer loop a rollback below a former process's final block stays
    /// withheld.
    IndexerLoopARollbackBelowAFormerProcessSFinalBlockStaysWithheld = 43232,
    /// Indexer loop a window under a lagging tag leaves the final block where it was.
    IndexerLoopAWindowUnderALaggingTagLeavesTheFinalBlockWhereItWas = 43233,
    /// Indexer loop a reorg that needs a replay withdraws the final block.
    IndexerLoopAReorgThatNeedsAReplayWithdrawsTheFinalBlock = 43234,
    /// Indexer loop a rollback below the final block clears it.
    IndexerLoopARollbackBelowTheFinalBlockClearsIt = 43235,
    /// Indexer loop a lagging poll after a replay stop stores no final block.
    IndexerLoopALaggingPollAfterAReplayStopStoresNoFinalBlock = 43236,
    /// Indexer loop a failed withdrawal is retried by a lagging poll: the
    /// one chain the trigger in `tests/sql/refuse_final_clear.sql` refuses.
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
    /// Anvil referrals: the chain whose added splitter's backfill outlives a
    /// session's end.
    AnvilReferralsEndedChain = 43252,
    /// Anvil referrals: the chain reorganised below the cursor an added
    /// splitter's backfill started at.
    AnvilReferralsReorgedChain = 43253,
    /// Anvil referrals: the chain whose endpoint answers an added splitter's
    /// logs outside the window read.
    AnvilReferralsMisplacedChain = 43254,
    /// Anvil referrals: the chain whose added splitter's backfill waits for an
    /// endpoint behind the cursor, then reads slowly.
    AnvilReferralsCaughtUpChain = 43255,
    /// Anvil referrals: the chain whose added splitter's read backfill is
    /// listed by a later session over an endpoint that falls behind right
    /// after.
    AnvilReferralsListedChain = 43256,
    /// Indexer loop a poll after a behind withdrawal restores the final block.
    IndexerLoopAPollAfterABehindWithdrawalRestoresTheFinalBlock = 43257,
    /// Indexer loop a poll after a behind withdrawal under a tag past the
    /// cursor withholds final reads.
    IndexerLoopAPollAfterABehindWithdrawalUnderATagPastTheCursorWithholdsFinalReads =
        43258,
    /// Anvil reorg: the chain whose reorged index is compared with a fresh one.
    AnvilReorgComparedChain = 43259,
    /// Anvil reorg: the chain that shares its wallets with the compared one.
    AnvilReorgBesideChain = 43260,
    /// Anvil reorg: the chain reorganised after a splitter was added to it.
    AnvilReorgAddedSplitterChain = 43261,
    /// Anvil reorg: the chain that loses a wallet two chains count.
    AnvilReorgUncountedChain = 43262,
    /// Anvil reorg: the other chain that loses it.
    AnvilReorgUncountedBesideChain = 43263,
    /// Users across chains: the chains that roll back and fold beside each
    /// other, in databases of the suite's own.
    UsersAcrossA = 43264,
    /// The second of them.
    UsersAcrossB = 43265,
    /// The third of them.
    UsersAcrossC = 43266,
    /// Anvil referrals chain.
    AnvilReferralsChain = 43300,
    /// Anvil reorg split chain.
    AnvilReorgSplitChain = 43301,
    /// Indexer loop a failed window names an endpoint with userinfo by its setting.
    IndexerLoopAFailedWindowNamesAnEndpointWithUserinfoByItsSetting = 43304,
    /// Indexer loop a window aborted in its fold is retried and counts once.
    IndexerLoopAWindowAbortedInItsFoldIsRetriedAndCountsOnce = 43305,
    /// Undo every table chain.
    UndoEveryTableChain = 43310,
    /// Undo refused chain.
    UndoRefusedChain = 43311,
    /// Undo depth chain.
    UndoDepthChain = 43312,
    /// Undo claimed chain.
    UndoClaimedChain = 43313,
    /// Undo unordered chain.
    UndoUnorderedChain = 43314,
    /// Undo beside chain, which no test writes past its first window.
    UndoBesideChain = 43315,
    /// Indexer loop a reorg below the final block within the depth rolls back.
    IndexerLoopAReorgBelowTheFinalBlockWithinTheDepthRollsBack = 43316,
    /// Undo plain pool chain.
    UndoPlainPoolChain = 43317,
    /// Undo several chain.
    UndoSeveralChain = 43318,
    /// Undo uncovered chain.
    UndoUncoveredChain = 43319,
    /// Indexer loop a log polls until its event is indexed.
    IndexerLoopALogPollsUntilItsEventIsIndexed = 43320,
    /// Indexer loop an event no subscription told is indexed at the renewal.
    IndexerLoopAnEventNoSubscriptionToldIsIndexedAtTheRenewal = 43321,
    /// Indexer loop an event during a poll is indexed.
    IndexerLoopAnEventDuringAPollIsIndexed = 43322,
    /// Indexer loop an endpoint without subscriptions is polled every interval.
    IndexerLoopAnEndpointWithoutSubscriptionsIsPolledEveryInterval = 43323,
    /// Indexer loop an unanswered socket holds up no poll.
    IndexerLoopAnUnansweredSocketHoldsUpNoPoll = 43324,
    /// Indexer loop an ended subscription is opened again.
    IndexerLoopAnEndedSubscriptionIsOpenedAgain = 43325,
    /// Indexer loop an unreadable push opens another subscription.
    IndexerLoopAnUnreadablePushOpensAnotherSubscription = 43326,
    /// Indexer loop a log far ahead ends its polls after a renewal time.
    IndexerLoopALogFarAheadEndsItsPollsAfterARenewalTime = 43327,
    /// Indexer loop an awaited block outlives a renewal.
    IndexerLoopAnAwaitedBlockOutlivesARenewal = 43328,
    /// Indexer loop a removed log rolls the chain back at once.
    IndexerLoopARemovedLogRollsTheChainBackAtOnce = 43329,
    /// Indexer loop a process killed in a window indexes each event once.
    IndexerLoopAProcessKilledInAWindowIndexesEachEventOnce = 43330,
    /// Indexer loop a question over many blocks never reads as behind.
    IndexerLoopAQuestionOverManyBlocksNeverReadsAsBehind = 43331,
    /// Indexer loop a failed question leaves the target and its report.
    IndexerLoopAFailedQuestionLeavesTheTargetAndItsReport = 43332,
    /// Indexer loop a waiting loop renews its report.
    IndexerLoopAWaitingLoopRenewsItsReport = 43333,
    /// Indexer loop a new verifier is subscribed to at once.
    IndexerLoopANewVerifierIsSubscribedToAtOnce = 43334,
    /// Indexer loop an event before the first subscription is indexed once confirmed.
    IndexerLoopAnEventBeforeTheFirstSubscriptionIsIndexedOnceConfirmed = 43336,
    /// Indexer loop a connection closed at once is opened again once an interval.
    IndexerLoopAConnectionClosedAtOnceIsOpenedAgainOnceAnInterval = 43337,
    /// Indexer loop a log left out of an answer is indexed by a later question.
    IndexerLoopALogLeftOutOfAnAnswerIsIndexedByALaterQuestion = 43338,
    /// Indexer loop an answer without an indexed event changes nothing.
    IndexerLoopAnAnswerWithoutAnIndexedEventChangesNothing = 43339,
    /// Indexer loop a window at the target asks for as many blocks as it may.
    IndexerLoopAWindowAtTheTargetAsksForAsManyBlocksAsItMay = 43340,
    /// Indexer loop a log left out is indexed after an error and a restart.
    IndexerLoopALogLeftOutIsIndexedAfterAnErrorAndARestart = 43341,
    /// Indexer loop an unlisted splitter's logs roll nothing back.
    IndexerLoopAnUnlistedSplitterSLogsRollNothingBack = 43342,
    /// Indexer loop a splitter's earlier logs roll nothing back.
    IndexerLoopASplitterSEarlierLogsRollNothingBack = 43343,
    /// Indexer loop a protocol event left out is read by a later question.
    IndexerLoopAProtocolEventLeftOutIsReadByALaterQuestion = 43344,
    /// Indexer loop an event between two subscriptions is indexed once confirmed.
    IndexerLoopAnEventBetweenTwoSubscriptionsIsIndexedOnceConfirmed = 43345,
    /// Logs a subscription writes none of the endpoint.
    LogsASubscriptionWritesNoneOfTheEndpoint = 43346,
    /// Indexer loop an unknown escrow topic left out stops the index later.
    IndexerLoopAnUnknownEscrowTopicLeftOutStopsTheIndexLater = 43347,
    /// Indexer loop a refused longer range leaves the new blocks read.
    IndexerLoopARefusedLongerRangeLeavesTheNewBlocksRead = 43348,
    /// Indexer loop an unanswered longer range is asked for once.
    IndexerLoopAnUnansweredLongerRangeIsAskedForOnce = 43349,
    /// Indexer loop a change already read is not read again.
    IndexerLoopAChangeAlreadyReadIsNotReadAgain = 43350,
    /// Indexer loop a removed log is polled for until the rollback.
    IndexerLoopARemovedLogIsPolledForUntilTheRollback = 43351,
    /// Indexer loop an event the polled endpoint lacks at subscribing is indexed.
    IndexerLoopAnEventThePolledEndpointLacksAtSubscribingIsIndexed = 43352,
    /// Indexer loop a log of a replaced block is awaited through the rollback.
    IndexerLoopALogOfAReplacedBlockIsAwaitedThroughTheRollback = 43353,
    /// Subscription log chain.
    SubscriptionLogChain = 43335,
    /// The chain id whose ENSIP-11 coin type, set with bit 31, is eden's.
    EdenCoinTypeTwin = 1_588_445_166,
    /// The eden testnet, `0xDEADBFEE`: bit 31 is already set, so its
    /// ENSIP-11 coin type is the id itself.
    EdenTestnet = 3_735_928_814,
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
