DROP INDEX "index_deployments_by_container_id";
-- #[toasty::breakpoint]
ALTER TABLE "deployments" DROP COLUMN "container_id";
-- #[toasty::breakpoint]
ALTER TABLE "deployments" DROP COLUMN "routing_config_inner_exposed_port";
