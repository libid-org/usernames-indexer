-- `ReferralSplitterV2` logs `BindFee` for every bind through it: what the
-- bind paid beside the list fee, a waived fee of one wei included, and two
-- outcomes `Referred` never carries, `waived` and `no_referral` (with the
-- zero referrer node). It journals as `referred`, with `paid` set; a
-- `Referred` row keeps `paid` NULL. A referral row lists a bind under its
-- referrer, so a `no_referral` bind has none. A `paid` share of zero makes no
-- escrow deposit, so only a share above zero has a delivery and a token. A
-- `Referred` share is above zero, so every row a build without these columns
-- writes still passes. An API before this release fails on a `waived` or
-- `no_referral` row, so a `ReferralSplitterV2` is listed only once the API
-- and every chain's indexer run this release.
ALTER TABLE names.events
    ADD COLUMN paid NUMERIC(78,0);
ALTER TABLE names.referrals
    ADD COLUMN paid NUMERIC(78,0),
    DROP CONSTRAINT referrals_outcome_check,
    ADD CONSTRAINT referrals_outcome_check
        CHECK (outcome IN ('paid', 'self_referral', 'refused', 'waived')),
    DROP CONSTRAINT referrals_check,
    ADD CONSTRAINT referrals_check
        CHECK ((outcome = 'paid' AND share > 0) = (delivery IS NOT NULL)),
    DROP CONSTRAINT referrals_check1,
    ADD CONSTRAINT referrals_check1
        CHECK ((outcome = 'paid' AND share > 0) = (token IS NOT NULL));
