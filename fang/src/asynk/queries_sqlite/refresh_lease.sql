UPDATE fang_tasks SET updated_at = $1 WHERE id = $2 AND state = 'in_progress'
