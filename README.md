# Academic RSS Telegram Bot

Track journal RSS and Atom feeds. Get Chinese paper summaries and searchable tags in Telegram.

| Command | Action |
| --- | --- |
| `/add URL`, `/del URL` | Add or remove a journal feed |
| `/list`, `/status` | Manage subscriptions and check feed health |
| `/now` | Check for new papers |
| `/tags`, `/search TERM` | Browse tags or find a paper by title words, DOI, or tag |
| `/saved`, `/settings` | Browse saved papers or toggle drafts |

In private chats, `/now` displays a temporary Telegram draft. With `DEEPSEEK_THINKING=enabled`, the draft can stream the reasoning text returned by DeepSeek. The default is non-thinking mode, with progress updates. Scheduled pushes send finished paper messages. [Telegram drafts](https://core.telegram.org/bots/api#sendmessagedraft) · [DeepSeek thinking mode](https://api-docs.deepseek.com/guides/thinking_mode/)

## Test

```bash
python3.14 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
python -m unittest discover -s tests -v
```

With the official Firestore emulator running locally, set `FIRESTORE_EMULATOR_HOST=127.0.0.1:8080` to include the database tests. [Firestore emulator](https://firebase.google.com/docs/emulator-suite/connect_firestore)

## Run and deploy

Copy `.env.example` to `.env`, fill in the values, and export them before running `uvicorn app:app --port 8080`. Use a test bot and test Firestore database for end-to-end testing.

See [deployment and migration](DEPLOY.md) for Secret Manager, the existing Cloud Run service, Cloud Scheduler, and GitHub auto-deploy. Edit [tags.yaml](tags.yaml) to curate the vocabulary.
