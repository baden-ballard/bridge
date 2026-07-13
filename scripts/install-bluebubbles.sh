#!/bin/bash
set -euo pipefail
# Documents manual steps to install BlueBubbles Server for Bridge.
# Run each step manually; this script is for reference.
echo "Manual install steps:"
echo "1. Download: https://github.com/BlueBubblesApp/bluebubbles-server/releases/latest"
echo "2. Open the .dmg, drag BlueBubbles.app → /Applications"
echo "3. Launch BlueBubbles.app, sign in with Apple ID"
echo "4. In the dashboard, set a password and note it for bridge.toml"
echo "5. Grant Full Disk Access + Accessibility in System Settings"
echo "6. For outbound tapbacks/typing: disable SIP (csrutil disable from Recovery)"
echo "   and Library Validation:"
echo "     sudo defaults write /Library/Preferences/com.apple.security.libraryvalidation.plist DisableLibraryValidation -bool true"
echo "7. In BB dashboard: enable Private API, install helper"
echo "8. Verify: curl http://127.0.0.1:1234/api/v1/ping?password=YOUR_PW"
