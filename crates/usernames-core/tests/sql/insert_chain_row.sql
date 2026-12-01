-- A chain row as a database built by migration 001 alone holds it.
INSERT INTO names.chains (chain_id, writer, cursor, proof_verifier, bind_fee)
VALUES ($1, 1, 42, '\x1111111111111111111111111111111111111111', 1000)
