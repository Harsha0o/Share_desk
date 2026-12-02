# Share Desk

Streamlit app: one source account, many destinations. It packs the chosen databases once, shares them, unpacks them in every destination and keeps the pack there. A destination that kept the pack can be the next source without a new pack.

The app moves no data itself. Each step calls `SHARE_ENGINE.CORE.ENGINE_APP(action, args)` in that account, and the engine runs the heavy work as ML jobs inside Snowflake.

This folder is self-contained. `engine_install.py`, `fleet.py` and `engine/` (the engine procs plus the bundled pack/unpack code) are copies from `../share_engine/`. If you change the engine there, copy these files again so that the version hash stays the same.

## Flow
1. **Source**: sign in (password + MFA, PAT, or key pair). Install or update the engine if the app asks.
2. **Destinations**: add accounts one by one, or upload a CSV with the columns `label, url (or account), user, password [passcode] or token`. Only destinations in the same region as the source can run.
3. **Packs & databases**: existing complete packs (source or kept copies) are listed first. "Use this pack" makes that account the source. You can also pick databases instead: the run packs only when no complete pack covers them.
4. **Run**: Pack (only if needed) → Share → Mount → Unpack → Keep pack → Verify (files and GB per stage). The page polls every 15 s.

## Run locally
```
pip install -r requirements.txt
streamlit run app.py
```
Logins stay in the browser session only. They are never written to disk.

## Deploy to Streamlit Community Cloud
1. Push only this folder to GitHub, as the repo root or as a subfolder. Do not commit any `secrets.toml`.
2. In share.streamlit.io, create a new app: choose the repo, branch, and main file `app.py` (or `<subfolder>/app.py`).
3. Under **Settings → Sharing**, allow only specific people.
4. Under **Settings → Secrets**, paste:
   ```
   [access]
   emails = ["you@company.com"]
   ```
   The app then refuses any viewer whose email is not on the list.

## Tests
- `python -m pytest test_pipeline.py -q`: offline, with a fake engine. It covers pack reuse, pack only when needed, `keep_pack`, the job lock, one failed destination, a dropped job counting as final, and an unknown engine version being updated.

## Known risks (from the audit, not fixed here)
- The engine procs run with ACCOUNTADMIN rights (owner's rights), and the destinations run code that comes from the source share.
- Tables with masking or row access policies copy as masked or filtered data, and the row checks do not catch it.
- Some object types (secrets, notebooks, models, grants, database roles) are not packed and not reported.
- "Write into existing databases" replaces objects with the same name, and no backup is made.
