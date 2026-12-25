# Azure deployment

> **Status: not deployed.** The Data Factory and Databricks files were written for this project and
> pass static checks (valid JSON and YAML, references that resolve, valid job arguments). They have
> not been run in Azure, so expect to adjust details on a first deployment.

## Cost before you start

Creating these resources can cost money. Check current prices in the
[Azure pricing calculator](https://azure.microsoft.com/pricing/calculator/).

| Resource | What you pay for |
|---|---|
| Databricks job | Virtual machine time plus Databricks units while the cluster runs. The largest item. |
| Data Factory | Activity runs and data movement time |
| ADLS Gen2 | Stored data and operations. Small at this scale. |

To limit it: the job uses a single-node cluster that ends with the job, both schedules start
paused, and you can set a budget alert on the resource group. Delete the resource group when you
finish.

## Prerequisites

- Azure subscription where you can create resources and assign roles
- [Azure CLI](https://learn.microsoft.com/cli/azure/) and
  [Databricks CLI](https://learn.microsoft.com/azure/databricks/dev-tools/cli/)
- Python 3.12 with this project's `requirements.txt`

## 1. Storage

```bash
az group create --name rg-retail-lakehouse --location <region>
az storage account create --name <lake-account> --resource-group rg-retail-lakehouse \
  --sku Standard_LRS --kind StorageV2 --hierarchical-namespace true \
  --allow-blob-public-access false --min-tls-version TLS1_2
az storage container create --account-name <lake-account> --name lake --auth-mode login
az storage container create --account-name <lake-account> --name extracts --auth-mode login
```

One account can serve as both source and lake for a trial. Upload generated files to `extracts`:

```bash
lakehouse generate --days 1 --landing ./extracts
az storage blob upload-batch --account-name <lake-account> --destination extracts \
  --source ./extracts --auth-mode login
```

## 2. Databricks

Create a workspace with Unity Catalog. Then give the job access to storage:

1. Create an access connector for Azure Databricks.
2. Give its managed identity **Storage Blob Data Contributor** on the lake account.
3. In the workspace, create a storage credential for it and an external location for
   `abfss://lake@<lake-account>.dfs.core.windows.net/`.
4. Grant the user or service principal that runs the job `READ FILES` and `WRITE FILES` on that
   location.

Deploy the job from the repository root:

```bash
databricks auth login --host https://<workspace>.azuredatabricks.net
databricks bundle validate --var storage_account=<lake-account>
databricks bundle deploy --target dev --var storage_account=<lake-account>
databricks bundle summary --var storage_account=<lake-account>   # shows the job
```

## 3. Data Factory

1. Create a factory with a system-assigned managed identity.
2. Give that identity **Storage Blob Data Reader** on the source account, **Storage Blob Data
   Contributor** on the lake account, and access to the workspace with permission to run the job.
3. Connect the factory to this repository with `azure/data_factory` as the root folder.
4. Fill in the placeholders in `trigger/tr_daily_0200_utc.json`.
5. Run `pl_retail_daily` manually with `runDate` set to a date that exists in `extracts`.
6. Start the trigger once that run succeeds.

No keys or passwords are needed: every connection uses a managed identity.

## 4. Query

Run [`sql/databricks_register_tables.sql`](../sql/databricks_register_tables.sql) to register the
tables in Unity Catalog. SQL warehouses and Power BI can then read `retail.gold`.

## 5. Clean up

This deletes everything in the group, including the data:

```bash
databricks bundle destroy --target dev --var storage_account=<lake-account>
az group delete --name rg-retail-lakehouse
```
