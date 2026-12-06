# Deploy and migrate

This guide updates the existing Cloud Run service `rss-bot` in `asia-east1`. Use the project and Firestore database that already hold the `users` collection. Record the active revision, scheduler configuration, and webhook URL before you start.

## Set up access

1. Enable Cloud Run, Cloud Build, Artifact Registry, Secret Manager, Firestore, and Cloud Scheduler in the existing project. Create a Docker repository named `rss-bot` in `asia-east1`.
2. Create a runtime service account such as `rss-bot-runtime`. Give it `roles/datastore.user` and grant `roles/secretmanager.secretAccessor` on each of the four secrets below.
3. Create a build service account such as `rss-bot-build`. Give it `roles/logging.logWriter` in the project, `roles/artifactregistry.writer` on the repository, `roles/run.developer` on the service, and `roles/iam.serviceAccountUser` on the runtime identity. The operator configuring the trigger also needs permission to act as the build account. [Cloud Build service accounts](https://docs.cloud.google.com/build/docs/securing-builds/configure-user-specified-service-accounts)

| Environment variable | Secret Manager name | Source |
| --- | --- | --- |
| `TELEGRAM_BOT_TOKEN` | `rss-bot-telegram-token` | Existing bot token |
| `DEEPSEEK_API_KEY` | `rss-bot-deepseek-key` | DeepSeek API key |
| `TELEGRAM_WEBHOOK_SECRET` | `rss-bot-webhook-secret` | Generate with `openssl rand -hex 32` |
| `SCHEDULER_SECRET` | `rss-bot-scheduler-secret` | Generate a separate value the same way |

Use numbered Secret Manager versions in the revision. The build account needs no access to these values. Keep credentials out of Git and Cloud Build configuration. [Cloud Run secrets](https://docs.cloud.google.com/run/docs/configuring/services/secrets)

`TELEGRAM_ALLOWED_USER_IDS` is a comma-separated list of numeric Telegram user IDs. For a group, also put its negative chat ID in `TELEGRAM_ALLOWED_CHAT_IDS`. Add existing intended recipients before cutover. The scheduler sends only to allowed private chats and groups.

## Build and test a revision

In Cloud Shell, run these commands from the project root. Check that the default Cloud Build account for the bootstrap build can push to the repository. Replace the project ID, Telegram IDs, and secret version numbers. Include any other environment variables and secret references that the new revision needs, since the two `--set` flags replace their respective lists.

```bash
PROJECT='your-project'
REGION=asia-east1
RUNTIME_SA="rss-bot-runtime@${PROJECT}.iam.gserviceaccount.com"
IMAGE="${REGION}-docker.pkg.dev/${PROJECT}/rss-bot/rss-bot"
TAG="migration-$(date -u +%Y%m%d%H%M%S)"

gcloud builds submit --project="$PROJECT" --tag="${IMAGE}:${TAG}" .

gcloud run deploy rss-bot --project="$PROJECT" --region="$REGION" \
  --image="${IMAGE}:${TAG}" --service-account="$RUNTIME_SA" \
  --port=8080 --command="" --args="" --timeout=600s \
  --set-env-vars='^|^GOOGLE_CLOUD_PROJECT=your-project|FIRESTORE_DATABASE=(default)|DEEPSEEK_MODEL=deepseek-flash|TELEGRAM_ALLOWED_USER_IDS=123456789|TELEGRAM_ALLOWED_CHAT_IDS=|DEEPSEEK_THINKING=disabled' \
  --set-secrets="TELEGRAM_BOT_TOKEN=rss-bot-telegram-token:1,DEEPSEEK_API_KEY=rss-bot-deepseek-key:1,TELEGRAM_WEBHOOK_SECRET=rss-bot-webhook-secret:1,SCHEDULER_SECRET=rss-bot-scheduler-secret:1" \
  --tag=migration --no-traffic
```

Check the tagged HTTPS URL. `GET /` should return 200, and both POST routes should return 403 without their respective secrets. Telegram needs to reach the service over public HTTPS. Confirm your Cloud Run ingress and Invoker settings permit this before switching traffic. [Cloud Run public access](https://docs.cloud.google.com/run/docs/authenticating/public)

## Switch traffic

1. Pause the existing Scheduler job and wait for its current run to finish. Route all traffic to the latest revision. Using the latest-revision target also allows the GitHub trigger to deploy future revisions.

   ```bash
   gcloud run services update-traffic rss-bot --project="$PROJECT" --region="$REGION" --to-latest
   ```

2. Register the webhook with the official service URL and the same secret version as the revision. Run this from an environment with the Python dependencies installed and permission to read the two secrets.

   ```bash
   RUN_URL='https://your-service.run.app'
   TELEGRAM_BOT_TOKEN="$(gcloud secrets versions access 1 --secret=rss-bot-telegram-token --project="$PROJECT")" \
   TELEGRAM_WEBHOOK_SECRET="$(gcloud secrets versions access 1 --secret=rss-bot-webhook-secret --project="$PROJECT")" \
     python manage_webhook.py --url "${RUN_URL}/webhook"
   ```

3. Edit the existing Scheduler job. Keep its schedule and time zone. Set the target to `POST $RUN_URL/trigger-daily` and add `X-Scheduler-Secret` with the current Scheduler secret. Set a 600-second attempt deadline and, for example, two retries with a 125-second minimum backoff. Restrict who can view or edit the job because its request header is visible in the job configuration. Resume the job and run it once. [Cloud Scheduler HTTP jobs](https://docs.cloud.google.com/scheduler/docs/creating)
4. Check `/list`, `/status`, `/now`, the Save button, and a subsequent scheduled delivery in the allowed Telegram chat. Inspect Cloud Run logs for delivery counts and errors.

To roll back, pause Scheduler, restore the prior Cloud Run revision and Scheduler configuration, and restore the prior webhook URL and secret if they changed. Disable the GitHub trigger during an incident if further pushes would deploy another revision. The old bot may resend papers only recorded by the new revision.

## Connect GitHub

Push the project to a private GitHub repository. In Cloud Build, connect it as a second-generation repository. Create a push trigger in the connection region for `^main$`, select the dedicated build service account, and set the build config path to `cloudbuild.yaml`. Enable the trigger after migration. It builds and tests the image, pushes it to Artifact Registry, and updates the existing Cloud Run service. [GitHub connection](https://docs.cloud.google.com/build/docs/automating-builds/github/connect-repo-github?generation=2nd-gen) · [Cloud Run deployment from Cloud Build](https://docs.cloud.google.com/build/docs/deploying-builds/deploy-cloud-run)

## Data and limits

- Existing `users/{chat_id}.urls`, `settings`, and `sent_links` stay in place. An old mode setting is left in Firestore. The bot checks legacy URL history and the previous delivery collection. Nothing needs to be deleted or copied.
- Shared Firestore collections track feed state, paper identities, analysis, and suggested tags. User subcollections track pauses, deliveries, saves, and tag counts. New analysis is shared across chats. Search covers deliveries tracked by this version.
- The bot uses a 72-hour window and limits older papers shown after adding a feed to three eligible items per feed. Conditionally fetched feeds retain recent paper references for push retries. A missing source abstract results in title-based classification. If DeepSeek fails, the original metadata is still delivered.
- An interruption after Telegram accepts a push but before Firestore records it can produce a duplicate on retry. Firestore write preconditions let only one worker acquire an active delivery lease. To clean old update receipts, enable Firestore TTL for `rss_bot_updates.expires_at`. [Firestore TTL](https://docs.cloud.google.com/sdk/gcloud/reference/firestore/fields/ttls/update)
- The webhook handles `/now` for up to 70 seconds. The scheduler processes subscribers within a 540-second budget. Logs contain timestamps, failure types, and counts. Keep URLs with embedded secrets out of subscriptions.
