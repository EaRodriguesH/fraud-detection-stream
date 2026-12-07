CREATE TABLE fraud_rules (
    id UUID PRIMARY KEY,
    code VARCHAR(64) NOT NULL UNIQUE,
    name VARCHAR(150) NOT NULL,
    rule_type VARCHAR(40) NOT NULL,
    enabled BOOLEAN NOT NULL DEFAULT TRUE,
    threshold_value NUMERIC(19, 2) NOT NULL DEFAULT 0,
    window_seconds INT NOT NULL DEFAULT 300,
    score_weight INT NOT NULL,
    parameters_json TEXT NOT NULL DEFAULT '{}',
    updated_at TIMESTAMP WITH TIME ZONE NOT NULL
);

CREATE TABLE processed_transactions (
    transaction_id VARCHAR(120) PRIMARY KEY,
    account_id VARCHAR(120) NOT NULL,
    amount NUMERIC(19, 2) NOT NULL,
    currency VARCHAR(10) NOT NULL,
    merchant_category VARCHAR(60) NOT NULL,
    country_code VARCHAR(10) NOT NULL,
    device_id VARCHAR(120) NOT NULL,
    event_timestamp TIMESTAMP WITH TIME ZONE NOT NULL,
    risk_score INT NOT NULL,
    decision VARCHAR(30) NOT NULL,
    triggered_rules_json TEXT NOT NULL DEFAULT '[]',
    processed_at TIMESTAMP WITH TIME ZONE NOT NULL,
    published_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_processed_tx_account ON processed_transactions (account_id, processed_at DESC);
CREATE INDEX idx_processed_tx_decision ON processed_transactions (decision, processed_at DESC);

CREATE TABLE manual_review_cases (
    id UUID PRIMARY KEY,
    transaction_id VARCHAR(120) NOT NULL UNIQUE REFERENCES processed_transactions(transaction_id) ON DELETE CASCADE,
    account_id VARCHAR(120) NOT NULL,
    amount NUMERIC(19, 2) NOT NULL,
    risk_score INT NOT NULL,
    priority VARCHAR(20) NOT NULL,
    status VARCHAR(30) NOT NULL,
    triggered_rules_json TEXT NOT NULL DEFAULT '[]',
    reviewer_username VARCHAR(120),
    resolution_notes TEXT,
    created_at TIMESTAMP WITH TIME ZONE NOT NULL,
    resolved_at TIMESTAMP WITH TIME ZONE
);

CREATE INDEX idx_manual_review_status ON manual_review_cases (status, created_at DESC);

INSERT INTO fraud_rules (id, code, name, rule_type, enabled, threshold_value, window_seconds, score_weight, parameters_json, updated_at)
VALUES
    ('11111111-1111-1111-1111-111111111101', 'HIGH_AMOUNT', 'High Single Transaction Amount', 'HIGH_AMOUNT', TRUE, 5000.00, 0, 45, '{}', NOW()),
    ('11111111-1111-1111-1111-111111111102', 'VELOCITY_COUNT_5M', 'High Transaction Frequency (5m)', 'VELOCITY_COUNT', TRUE, 5.00, 300, 40, '{}', NOW()),
    ('11111111-1111-1111-1111-111111111103', 'VELOCITY_AMOUNT_10M', 'High Cumulative Spend (10m)', 'VELOCITY_AMOUNT', TRUE, 10000.00, 600, 35, '{}', NOW()),
    ('11111111-1111-1111-1111-111111111104', 'HIGH_RISK_COUNTRY', 'Transaction From High-Risk Country', 'HIGH_RISK_COUNTRY', TRUE, 0.00, 0, 30, '{"countries":["XX","ZZ","KP"]}', NOW()),
    ('11111111-1111-1111-1111-111111111105', 'NEW_DEVICE_HIGH_VALUE', 'Unseen Device With Elevated Value', 'NEW_DEVICE_HIGH_VALUE', TRUE, 1500.00, 0, 25, '{}', NOW());
