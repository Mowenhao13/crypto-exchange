INSERT IGNORE INTO users (
    user_id, username, email, password_hash, status, created_at
) VALUES
    (7, 'demo_7', 'demo-7@local.invalid', '!', 1, 0),
    (8, 'demo_8', 'demo-8@local.invalid', '!', 1, 0),
    (666, 'demo_666', 'demo-666@local.invalid', '!', 1, 0);
