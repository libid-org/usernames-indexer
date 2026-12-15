-- Hold every handle row, so a read of them waits until this transaction
-- ends.
LOCK TABLE names.handles IN ACCESS EXCLUSIVE MODE
