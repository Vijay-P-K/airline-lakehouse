# Databricks Free Edition (serverless only, Unity Catalog volumes, no Kafka egress, no S3 external locations).
# Verify your catalog name (often "workspace") and create the volumes once:
#   CREATE SCHEMA IF NOT EXISTS workspace.landing;
#   CREATE VOLUME IF NOT EXISTS workspace.landing.raw;          -- simulator files land here
#   CREATE VOLUME IF NOT EXISTS workspace.landing.checkpoints;  -- streaming/Auto Loader state
#   CREATE VOLUME IF NOT EXISTS workspace.landing.artifacts;    -- the built wheel

env: free, 
catalog: workspace, 
landing: /Volumes/workspace/landing/raw, 
checkpoints: /Volumes/workspace/landing/checkpoints