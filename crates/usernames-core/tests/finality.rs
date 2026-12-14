//! The rule that decides the newest block an indexer calls final.

use usernames_core::indexer::Finality;

#[test]
fn every_rule_reads_back_from_its_key() {
    for rule in Finality::ALL {
        assert_eq!(rule.to_string().parse::<Finality>().unwrap(), rule);
    }
    assert!("Finalized".parse::<Finality>().is_err());
    assert!("latest".parse::<Finality>().is_err());
}
