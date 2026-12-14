#!/bin/zsh
set -eu
cd "${0:A:h}"
if ! command -v node >/dev/null; then
  echo 'Install Node.js 20+ or run node export.js from a terminal with Node.js on PATH.'
  exit 1
fi
sourceFile=$(/usr/bin/osascript -e 'POSIX path of (choose file with prompt "Select the saved StarUML project (.mdj)" of type {"mdj"})') || exit 0
output=$(/usr/bin/osascript -e 'POSIX path of (choose folder with prompt "Choose a dedicated destination folder for SQL files")') || exit 0
mode=$(/usr/bin/osascript -e 'button returned of (display dialog "Export SQL now, or wait for Tools → PostgreSQL DDL → Generate DDL files. Matching SQL files will be replaced in this folder. Stop Tools mode with Ctrl+C." buttons {"Cancel", "Export SQL now", "Tools"} default button "Tools" cancel button "Cancel")') || exit 0
if [[ "$mode" == "Tools" ]]; then
  exec node export.js "$sourceFile" "$output" --watch --overwrite
else
  exec node export.js "$sourceFile" "$output" --sql-only --overwrite
fi
