# PostToolUse prefilter for drain_next.py (hooks/hooks.json starts this with /bin/sh).
# Most tool calls come from subagents, which never claim mail, so they end here without
# starting Python. Only the part before tool_input counts: a tool's own data may hold an
# agent_id. With privacy fences configured, every call goes through so it can latch one.
LC_ALL=C
input=$(cat)
head=${input%%'"tool_input":'*}
fences=$HOME/.config/llm-intercom/fences.json
case $head in
  *'"agent_id":'*) [ -n "${LLM_INTERCOM_FENCES+set}" ] || [ -e "$fences" ] || [ -L "$fences" ] || exit 0 ;;
esac
printf '%s' "$input" | python3 -B "${0%/*}/drain_next.py"
