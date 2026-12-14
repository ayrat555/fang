SELECT pg_advisory_xact_lock(hashtext('fang_tasks'), hashtext($1))
