name: WhatsApp Media AI Bot

on:
  workflow_dispatch:
  schedule:
    - cron: '0 */4 * * *'

concurrency:
  group: whatsapp-bot-singleton
  cancel-in-progress: true

permissions:
  contents: write
  actions: write

jobs:
  run-wa-bot:
    runs-on: ubuntu-latest
    timeout-minutes: 350

    steps:
      - name: Checkout repository
        uses: actions/checkout@v4
        with:
          token: ${{ secrets.GH_PAT || secrets.GITHUB_TOKEN }}

      - name: Setup Node.js
        uses: actions/setup-node@v4
        with:
          node-version: '20'

      - name: Install yt-dlp, ffmpeg and Playwright Chromium
        run: |
          which ffmpeg || (sudo apt-get update && sudo apt-get install -y ffmpeg)
          sudo curl -L https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp -o /usr/local/bin/yt-dlp
          sudo chmod a+rx /usr/local/bin/yt-dlp
          pip3 install --break-system-packages -U curl_cffi || true
          npm install
          npm install --no-save playwright
          npx playwright install chromium --with-deps

      - name: Run WhatsApp Bot (24/7 Permanent)
        env:
          ADMIN_PHONE: ${{ secrets.ADMIN_PHONE }}
          GEMINI_API_KEY: ${{ secrets.GEMINI_API_KEY }}
          GH_TOKEN: ${{ secrets.GH_PAT || secrets.GITHUB_TOKEN }}
        run: |
          mkdir -p data/wa_session data/users
          git config user.name "github-actions[bot]"
          git config user.email "github-actions[bot]@users.noreply.github.com"

          save_data() {
            git fetch origin main || true
            git reset --soft origin/main || true
            git reset HEAD . 2>/dev/null || true
            git add data/
            if ! git diff --cached --quiet; then
              git commit -m "Sync WhatsApp session, user cookies and bot data"
              git push origin main || true
            fi
          }

          trap save_data EXIT

          (
            while true; do
              sleep 300
              save_data
            done
          ) &
          WATCHER_PID=$!

          timeout 19200 node wa-bot.js || true
          kill $WATCHER_PID 2>/dev/null || true
          save_data

          gh workflow run wa-bot.yml --repo ${{ github.repository }} || true
