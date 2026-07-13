#!/bin/bash
# Run Bridge in the foreground. Execute this in Terminal so Bridge
# inherits Terminal's Accessibility permission for typing indicators.
cd "$(dirname "$0")/.."
source "$HOME/.cargo/env" 2>/dev/null
exec ./target/release/bridge
