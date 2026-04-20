//Index pada Account nodes
CREATE INDEX account_id IF NOT EXISTS FOR (a:Account) ON (a.account_id);
CREATE INDEX account_fraud IF NOT EXISTS FOR (a:Account) ON (a.fraud_bool);
CREATE INDEX account_score IF NOT EXISTS FOR (a:Account) ON (a.rule_based_fraud_score);

//Index pada DeviceCluster nodes
CREATE INDEX device_os IF NOT EXISTS FOR (d:DeviceCluster) ON (d.device_os):
CREATE INDEX device_fraud IF NOT EXISTS FOR (d:DeviceCluster) ON (d.device_fraud_count):

//Index pada BirthDateCluster nodes
CREATE INDEX dob_shared IF NOT EXISTS FOR (b:BirthDateCluster) ON (b.is_dob_shared):

//Constraint untuk uniqueness
CREATE CONSTRAINT account_unique IF NOT EXISTS FOR (a:Account) REQUIRE a.account_id IS UNIQUE;