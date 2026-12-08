# Deriv Price Alert Bot (GitHub Actions, private)

A personal Telegram bot for Deriv price alerts that runs free on GitHub Actions. Every 5 minutes GitHub starts `bot.py`, which reads your new Telegram messages, checks Deriv prices, sends alerts and scheduled updates, and saves its data in an encrypted file on a branch called `state`. Nothing has to stay online between runs, and only your Telegram account can use the bot. Messages from anyone else are ignored.

Because it runs on a timer, replies and alerts arrive on the next run, usually within 5 to 15 minutes (GitHub sometimes delays scheduled runs when it is busy). Alerts still catch short spikes, because each run looks at every 1 minute candle since the previous run, not only the current price.

## Commands

Type `/` in Telegram to see the menu. `/setalert R_100 1500` sets an alert (the bot works out above or below from the current price, or you can add `above` or `below`). `/myalerts` and `/cancelalert 3` manage alerts. `/price R_100 frxEURUSD` shows current prices. `/every R_100 30` sends an update every 30 minutes, `/daily R_100 08:00` sends one every day at 8am, and `/schedules` and `/unschedule 2` manage them. `/timezone Africa/Lagos` sets the timezone for daily updates. `/pairs volatility` lists matching Deriv symbols. `/status` shows your counts and the time of the last check.

## Setup

First stop the old Render worker (suspend or delete it). Telegram only lets one program read the bot's messages, so if Render is still running, this version will not receive anything.

Create a new public repository on GitHub and upload `bot.py`, `requirements.txt`, `.gitignore`, `README.md` and the `.github/workflows/bot.yml` file (keep that exact folder path). A public repository gets unlimited free Actions minutes. The code has no secrets in it and the saved alerts are encrypted, so public is safe. A private repository works too, but the free plan includes only about 2,000 minutes a month, so change the schedule in `bot.yml` to `*/30 * * * *` to stay inside it.

Generate an encryption key for the state file on your computer:

```
pip install cryptography
python -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

Keep a copy of this key. If it is lost or changed, the bot cannot read its saved alerts.

In the repository open Settings, then Secrets and variables, then Actions, and add these repository secrets: `TELEGRAM_BOT_TOKEN` (from BotFather), `STATE_KEY` (the key you just generated), `OWNER_IDS` (your Telegram user ID from @userinfobot) and `DERIV_APP_ID` (118526). The timezone defaults to Africa/Lagos; to change the default, add a repository variable named `DEFAULT_TZ`, or just use `/timezone` in Telegram.

Then open the Actions tab, enable workflows if GitHub asks, select "Deriv price bot" and click "Run workflow" once. Send `/start` to your bot and the reply comes on the next run. After that it runs by itself every 5 minutes.

## Changing how often it runs

The timer is the `cron` line in `.github/workflows/bot.yml`. `2-59/5 * * * *` means every 5 minutes, which is GitHub's minimum. `*/15 * * * *` means every 15 minutes. Cron times are in UTC. Your own update times (`/every` and `/daily`) are set in Telegram and follow your timezone, but they can only be as precise as this timer.

## Things to know

GitHub turns off scheduled workflows in public repositories after 60 days without repository activity. This bot pushes its state branch on every run, which counts as activity, but if the Actions tab ever shows the workflow as disabled, click "Enable workflow".

To test on your own computer, set the same four values as environment variables (`set NAME=value` on Windows, `export NAME=value` on Mac or Linux), run `pip install -r requirements.txt`, then `python bot.py`. Each run does one pass and exits, and the data is kept in `state.enc` in the same folder.
