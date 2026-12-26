# Provisioning the backup bucket and its writer

The record behind [RECOVERY.md](../RECOVERY.md)'s *Provisioning the bucket and
the writer*: the block that created `co-gcs-broker-backup` and
`co-broker-backup` on 2026-09-10. Moved out of the runbook in
CannObserv/broker#167 to keep it inside its context budget. History: a rebuilt
node reuses both, so nothing here is a step a rebuild runs; the next cluster's
bucket starts from it. The key's install on the node stayed in the runbook.

## The block, as run

**Done 2026-09-10.** The writer is the account the block below creates,
`co-broker-backup` in project `co-gcs`; the block is kept as it was run, for the
next cluster. Run it from a workstation with `roles/storage.admin`: the node's
identity cannot read the bucket's own metadata, so the location and the
lifecycle rule are verifiable only from there (the same blindness replicator's
writer has). The one value this record does not carry is the location - it was
created to match `co-gcs-blobs`, and the node cannot read it back; the
`describe` at the end of the block is where to confirm both it and the rule.

```bash
PROJECT=co-gcs
BUCKET=co-gcs-broker-backup
SA=co-broker-backup

gcloud storage buckets create "gs://$BUCKET" --project="$PROJECT" --location=<same as co-gcs-blobs> \
    --uniform-bucket-level-access --public-access-prevention
printf '{"rule":[{"action":{"type":"Delete"},"condition":{"age":30}}]}\n' > /tmp/lifecycle.json
gcloud storage buckets update "gs://$BUCKET" --lifecycle-file=/tmp/lifecycle.json
gcloud storage buckets describe "gs://$BUCKET" --format="yaml(location, lifecycle_config)"
#   those are `gcloud storage`'s key names; the API's camelCase spellings print nothing rather than erroring

gcloud iam service-accounts create "$SA" --project="$PROJECT" --display-name="co-broker RDB backup writer"
for role in roles/storage.objectCreator roles/storage.objectViewer; do
    gcloud storage buckets add-iam-policy-binding "gs://$BUCKET" \
        --member="serviceAccount:$SA@$PROJECT.iam.gserviceaccount.com" --role="$role"
done
gcloud iam service-accounts keys create co-broker-backup.json \
    --iam-account="$SA@$PROJECT.iam.gserviceaccount.com"
```

From the same section, moved out in CannObserv/broker#230:

Two predefined roles rather than replicator's custom one, because the backup
needs no `update`: `objectCreator` is `create` alone, `objectViewer` is `get`
and `list`, and nothing in either deletes or overwrites.
