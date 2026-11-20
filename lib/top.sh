# shellcheck shell=bash
# ==============================================================================
# /usr/lib/pelago/top.sh — Single-screen live monitor for Pelago pools & vaults
# ==============================================================================

pelago_top_usage() {
  cat <<EOF
pelago top / pelago-top — Live single-screen monitor for Pelago pools, staging, and reconcilers

Usage:
  pelago-top [<vault>] [--pool <pool>] [--interval <sec>] [--once]
  pelago top [<vault>] [--pool <pool>] [--interval <sec>] [--once]

Options:
  -v, --vault <vault>      Monitor only <vault> (and its backing pool)
  -p, --pool <pool>        Monitor only <pool> and its member vaults
  -i, --interval <sec>     Refresh interval in seconds (default: 2)
  -1, --once, --no-loop    Print one frame and exit cleanly (auto when non-TTY)
  -h, --help               Show this help text

Interactive keys:
  h / H / ?                Toggle help & color legend
  r                        Force immediate refresh
  q                        Quit
EOF
}

# Resolve terminal geometry into _TOP_ROWS and _TOP_COLS (0 means unbounded).
_pelago_top_term_size() {
  local snap_once="${1:-0}"
  _TOP_ROWS=0
  _TOP_COLS=0

  local env_r="${PELAGO_TOP_ROWS:-}" env_c="${PELAGO_TOP_COLS:-}"
  if [[ "${env_r}" =~ ^[0-9]+$ ]] && (( env_r > 0 )); then
    _TOP_ROWS="${env_r}"
  fi
  if [[ "${env_c}" =~ ^[0-9]+$ ]] && (( env_c > 0 )); then
    _TOP_COLS="${env_c}"
  fi

  if [[ -t 1 ]]; then
    if (( _TOP_ROWS == 0 || _TOP_COLS == 0 )); then
      local sz="" st_r=0 st_c=0
      if sz="$(stty size </dev/tty 2>/dev/null || true)" && [[ "${sz}" =~ ^([0-9]+)[[:space:]]+([0-9]+)$ ]]; then
        st_r="${BASH_REMATCH[1]}"
        st_c="${BASH_REMATCH[2]}"
      else
        st_r="$(tput lines 2>/dev/null || echo "${LINES:-24}")"
        st_c="$(tput cols 2>/dev/null || echo "${COLUMNS:-100}")"
      fi
      [[ "${st_r}" =~ ^[0-9]+$ ]] && (( st_r > 0 )) || st_r=24
      [[ "${st_c}" =~ ^[0-9]+$ ]] && (( st_c > 0 )) || st_c=100
      (( _TOP_ROWS == 0 )) && _TOP_ROWS="${st_r}"
      (( _TOP_COLS == 0 )) && _TOP_COLS="${st_c}"
    fi
    if (( snap_once == 1 )) && ! { [[ "${env_r}" =~ ^[0-9]+$ ]] && (( env_r > 0 )); }; then
      (( _TOP_ROWS > 3 )) && _TOP_ROWS=$(( _TOP_ROWS - 1 ))
    fi
  fi
  return 0
}

# Middle-truncate text to max_len, preserving ~55% front and ~45% end around "...".
_pelago_top_middle_trunc() {
  local s="${1:-}" max_len="${2:-0}"
  if (( max_len <= 0 )); then
    return 0
  fi
  local len="${#s}"
  if (( len <= max_len )); then
    printf '%s' "${s}"
    return 0
  fi
  if (( max_len <= 3 )); then
    printf '%s' "${s:0:max_len}"
    return 0
  fi
  local avail=$(( max_len - 3 ))
  local head_len=$(( (avail * 55 + 50) / 100 ))
  (( head_len < 1 )) && head_len=1
  local tail_len=$(( avail - head_len ))
  # Guard tail_len > 0 because ${s: -0} expands to the whole string in bash.
  if (( tail_len > 0 )); then
    printf '%s...%s' "${s:0:head_len}" "${s: -${tail_len}}"
  else
    printf '%s...' "${s:0:head_len}"
  fi
  return 0
}

# Fit a reconciler log line to max_len, middle-truncating long unit/file names when structured.
_pelago_top_fit_log() {
  local line="${1//$'\r'/}"
  line="${line//$'\t'/ }"
  local max_len="${2:-0}"
  if (( max_len <= 0 || ${#line} <= max_len )); then
    printf '%s' "${line}"
    return 0
  fi

  local re_arrow='^(.+[[:space:]])((/[^[:space:]:]+|disk[0-9]+):)(.+)([[:space:]]+\([^()]*\)[[:space:]]+->[[:space:]]+.+)$'
  local re_size='^(.+[[:space:]])((/[^[:space:]:]+|disk[0-9]+):)(.+)([[:space:]]+\([0-9]+(\.[0-9]+)?[[:space:]]+(B|KiB|MiB|GiB|TiB|PiB)\).*)$'
  local re_paren='^(.+[[:space:]])((/[^[:space:]:]+|disk[0-9]+):)(.+)([[:space:]]+\([^()]*(\([^()]*\)[^()]*)*\).*)$'
  local re_quoted="^(.+')([^']+)('.*)$"

  local matched=0 p1="" p2="" p4="" p5=""
  if [[ "${line}" =~ ${re_arrow} ]]; then
    matched=1
    p1="${BASH_REMATCH[1]}"
    p2="${BASH_REMATCH[2]}"
    p4="${BASH_REMATCH[4]}"
    p5="${BASH_REMATCH[5]}"
  elif [[ "${line}" =~ ${re_size} ]]; then
    matched=1
    p1="${BASH_REMATCH[1]}"
    p2="${BASH_REMATCH[2]}"
    p4="${BASH_REMATCH[4]}"
    p5="${BASH_REMATCH[5]}"
  elif [[ "${line}" =~ ${re_paren} ]]; then
    matched=1
    p1="${BASH_REMATCH[1]}"
    p2="${BASH_REMATCH[2]}"
    p4="${BASH_REMATCH[4]}"
    p5="${BASH_REMATCH[5]}"
  fi

  if (( matched == 1 )); then
    local budget=$(( max_len - ${#p1} - ${#p2} - ${#p5} ))
    if (( budget < 12 && ${#p2} > 14 )); then
      local src_dir="${p2%:}"
      local src_short=".../${src_dir##*/}"
      if (( ${#src_short} + 1 < ${#p2} && ${#src_short} <= 13 )); then
        p2="${src_short}:"
      else
        p2="$(_pelago_top_middle_trunc "${src_dir}" 13):"
      fi
      budget=$(( max_len - ${#p1} - ${#p2} - ${#p5} ))
    fi
    if (( budget >= 7 )); then
      line="${p1}${p2}$(_pelago_top_middle_trunc "${p4}" "${budget}")${p5}"
    fi
  elif [[ "${line}" =~ ${re_quoted} ]]; then
    p1="${BASH_REMATCH[1]}"
    p2="${BASH_REMATCH[2]}"
    local p3="${BASH_REMATCH[3]}"
    local q_budget=$(( max_len - ${#p1} - ${#p3} ))
    if (( q_budget >= 7 )); then
      line="${p1}$(_pelago_top_middle_trunc "${p2}" "${q_budget}")${p3}"
    fi
  fi

  if (( ${#line} > max_len )); then
    if (( max_len <= 3 )); then
      line="${line:0:max_len}"
    else
      line="${line:0:$(( max_len - 3 ))}..."
    fi
  fi
  printf '%s' "${line}"
  return 0
}

# Measure visible column width of a line ignoring ANSI SGR sequences into _TOP_VIS_LEN.
_pelago_top_vis_len() {
  local s="${1//$'\r'/}"
  s="${s//$'\t'/ }"
  local ansi_re=$'^([^\033]*)(\033\\[[0-9;]*m)(.*)$'
  local vlen=0
  while [[ "${s}" =~ ${ansi_re} ]]; do
    vlen=$(( vlen + ${#BASH_REMATCH[1]} ))
    s="${BASH_REMATCH[3]}"
  done
  vlen=$(( vlen + ${#s} ))
  _TOP_VIS_LEN="${vlen}"
  return 0
}

# Clip line to max_cols visible characters preserving ANSI SGR codes.
# Outputs via _TOP_CLIP_OUT and _TOP_CLIP_VIS to avoid subshell forks.
_pelago_top_clip_line() {
  local raw="${1//$'\r'/}"
  raw="${raw//$'\t'/ }"
  local max_cols="${2:-0}"

  _pelago_top_vis_len "${raw}"
  local vis="${_TOP_VIS_LEN}"
  if (( max_cols <= 0 || vis <= max_cols )); then
    _TOP_CLIP_OUT="${raw}"
    _TOP_CLIP_VIS="${vis}"
    return 0
  fi

  local limit="${max_cols}" ellipsis=""
  if (( max_cols > 3 )); then
    limit=$(( max_cols - 3 ))
    ellipsis="..."
  fi

  local s="${raw}" out="" rem="${limit}" in_style=0
  local ansi_re=$'^([^\033]*)(\033\\[[0-9;]*m)(.*)$'
  while [[ "${s}" =~ ${ansi_re} ]]; do
    local txt="${BASH_REMATCH[1]}"
    local esc="${BASH_REMATCH[2]}"
    s="${BASH_REMATCH[3]}"
    if (( ${#txt} > 0 )); then
      if (( ${#txt} >= rem )); then
        out+="${txt:0:rem}"
        rem=0
        break
      fi
      out+="${txt}"
      rem=$(( rem - ${#txt} ))
    fi
    out+="${esc}"
    if [[ "${esc}" == $'\033[0m' || "${esc}" == $'\033[m' ]]; then
      in_style=0
    else
      in_style=1
    fi
  done
  if (( rem > 0 && ${#s} > 0 )); then
    out+="${s:0:rem}"
  fi
  out+="${ellipsis}"
  if (( in_style == 1 )) && [[ -n "${c_rst:-}" ]]; then
    out+="${c_rst}"
  fi
  _TOP_CLIP_OUT="${out}"
  _TOP_CLIP_VIS="${max_cols}"
  return 0
}

# Scheme 3 (Direction + Intensity) bar fill color based on read/write bytes per second.
_pelago_top_io_color() {
  local r="${1:-0}" w="${2:-0}"
  local hi=$(( 150 * 1024 * 1024 ))
  local burst=$(( 300 * 1024 * 1024 ))
  if (( r <= 0 && w <= 0 )); then
    printf '%s' "${c_dim:-}"
  elif (( r > 0 && w > 0 )); then
    if (( r + w >= hi )); then
      printf '%s' "${c_bmagenta:-}"
    else
      printf '%s' "${c_yellow:-}"
    fi
  elif (( w > 0 )); then
    if (( w > burst )); then
      printf '%s' "${c_bmagenta:-}"
    elif (( w >= hi )); then
      printf '%s' "${c_yellow:-}"
    else
      printf '%s' "${c_green:-}"
    fi
  else
    if (( r >= hi )); then
      printf '%s' "${c_bcyan:-}"
    else
      printf '%s' "${c_cyan:-}"
    fi
  fi
  return 0
}

_pelago_top_pct_color() {
  local pct="${1:-0}"
  if (( pct >= 90 )); then
    printf '%s' "${c_red:-}"
  elif (( pct >= 80 )); then
    printf '%s' "${c_yellow:-}"
  fi
  return 0
}

_pelago_top_bar() {
  local pct="${1:-0}" width="${2:-10}" use_ascii="${3:-0}" fill_col="${4:-}" pct_col="${5:-}"
  (( pct < 0 )) && pct=0
  (( pct > 100 )) && pct=100
  local filled=$(( pct * width / 100 ))
  (( pct > 0 && filled == 0 )) && filled=1
  local empty=$(( width - filled ))
  local fch="▪" ech="·"
  if (( use_ascii == 1 )); then
    fch="#"
    ech="."
  fi
  local filled_str="" empty_str="" k
  for (( k = 0; k < filled; k++ )); do filled_str+="${fch}"; done
  for (( k = 0; k < empty; k++ )); do empty_str+="${ech}"; done
  if (( use_ascii == 0 )) && [[ -n "${c_rst:-}" ]]; then
    local pct_str
    if [[ -n "${pct_col}" ]]; then
      printf -v pct_str '%s%3d%%%s' "${pct_col}" "${pct}" "${c_rst}"
    else
      printf -v pct_str '%3d%%' "${pct}"
    fi
    printf '[%s%s%s%s%s] %s' "${fill_col}" "${filled_str}" "${c_rst}${c_dim}" "${empty_str}" "${c_rst}" "${pct_str}"
  else
    printf '[%s%s] %3d%%' "${filled_str}" "${empty_str}" "${pct}"
  fi
  return 0
}

_pelago_top_fmt_duration() {
  local s="${1:-0}"
  (( s < 0 )) && s=0
  if (( s >= 3600 )); then
    printf '%dh%02dm' "$(( s / 3600 ))" "$(( (s % 3600) / 60 ))"
  elif (( s >= 60 )); then
    printf '%dm%02ds' "$(( s / 60 ))" "$(( s % 60 ))"
  else
    printf '%ds' "${s}"
  fi
}

_pelago_top_fmt_rate() {
  local bps="${1:-0}"
  (( bps <= 0 )) && { printf '%s' "--"; return 0; }
  if (( bps >= 1024 * 1024 * 1024 )); then
    awk "BEGIN {printf \"%.2f GiB/s\", ${bps} / (1024^3)}"
  elif (( bps >= 1024 * 1024 )); then
    awk "BEGIN {printf \"%.1f MiB/s\", ${bps} / (1024^2)}"
  elif (( bps >= 1024 )); then
    awk "BEGIN {printf \"%.1f KiB/s\", ${bps} / 1024}"
  else
    printf '%d B/s' "${bps}"
  fi
}

# Flush frame lines anchored to row 1, clipped to cols and capped to rows without trailing scroll.
_pelago_top_flush_frame() {
  local rows="$1" cols="$2" live_tty="$3"
  shift 3
  local -a lines=("$@")
  local n=${#lines[@]}

  if (( rows > 0 && n > rows )); then
    local hidden=$(( n - rows + 1 ))
    lines=("${lines[@]:0:rows}")
    if (( rows >= 3 )); then
      lines[$(( rows - 1 ))]="  ${c_dim:-}... (+${hidden} more line(s) hidden; enlarge terminal or filter with -v/-p)${c_rst:-}"
    fi
    n=${#lines[@]}
  fi

  if (( live_tty == 1 )); then
    local out=$'\033[?2026h' i row_esc
    for (( i = 0; i < n; i++ )); do
      _pelago_top_clip_line "${lines[i]}" "${cols}"
      printf -v row_esc '\033[%d;1H' "$(( i + 1 ))"
      out+="${row_esc}${_TOP_CLIP_OUT}"
      # Avoid VT100 pending-wrap erasing the final column when a line fills exact terminal width.
      if (( cols == 0 || _TOP_CLIP_VIS < cols )); then
        out+=$'\033[K'
      fi
    done
    if (( rows > 0 && n < rows )); then
      printf -v row_esc '\033[%d;1H\033[J' "$(( n + 1 ))"
      out+="${row_esc}"
    fi
    out+=$'\033[?2026l'
    printf '%s' "${out}"
  else
    local line
    for line in "${lines[@]}"; do
      if (( cols > 0 )); then
        _pelago_top_clip_line "${line}" "${cols}"
        printf '%s\n' "${_TOP_CLIP_OUT}"
      else
        printf '%s\n' "${line}"
      fi
    done
  fi
  return 0
}

pelago_top_main() {
  pelago_init_paths
  local filter_vault="" filter_pool="" interval="2" once=0
  while (( $# > 0 )); do
    case "$1" in
      -h|--help|help)
        pelago_top_usage
        return 0
        ;;
      -v|--vault)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: $1 requires a vault name." >&2; return 1; }
        shift; filter_vault="$1"
        ;;
      -p|--pool)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: $1 requires a pool name." >&2; return 1; }
        shift; filter_pool="$1"
        ;;
      -i|--interval)
        (( $# >= 2 )) && [[ -n "${2:-}" ]] || { echo "ERROR: $1 requires seconds." >&2; return 1; }
        shift; interval="$1"
        ;;
      --interval=*)
        interval="${1#*=}"
        ;;
      -1|--once|--no-loop)
        once=1
        ;;
      -*)
        echo "ERROR: Unknown option '$1' for top." >&2
        pelago_top_usage >&2
        return 1
        ;;
      *)
        if [[ -z "${filter_vault}" ]]; then
          filter_vault="$1"
        else
          echo "ERROR: Unexpected argument '$1'." >&2
          return 1
        fi
        ;;
    esac
    shift
  done

  if [[ ! "${interval}" =~ ^[0-9]+([.][0-9]+)?$ ]]; then
    echo "ERROR: Invalid --interval '${interval}' (expected positive number of seconds)." >&2
    return 1
  fi

  local is_tty=0 use_color=0 use_ascii=1
  if [[ -t 1 && "${once}" -eq 0 ]]; then
    is_tty=1
    use_color=1
    use_ascii=0
  elif [[ -t 1 ]]; then
    use_color=1
    use_ascii=0
  fi
  if (( once == 0 && is_tty == 0 )); then
    once=1
  fi

  local c_rst="" c_bold="" c_dim="" c_cyan="" c_bcyan="" c_green="" c_yellow="" c_red="" c_bmagenta=""
  if (( use_color == 1 )); then
    c_rst=$'\033[0m'
    c_bold=$'\033[1m'
    c_dim=$'\033[2m'
    c_cyan=$'\033[36m'
    c_bcyan=$'\033[1;36m'
    c_green=$'\033[32m'
    c_yellow=$'\033[33m'
    c_red=$'\033[31m'
    c_bmagenta=$'\033[1;35m'
  fi

  declare -A _top_prev_bytes=()
  declare -A _top_prev_ts=()
  declare -A _top_prev_tmp_bytes=()
  declare -A _top_prev_tmp_ts=()
  declare -A _top_prev_dstat_r=()
  declare -A _top_prev_dstat_w=()
  declare -A _top_prev_dstat_ms=()

  _PELAGO_TOP_TTY_ACTIVE=0
  _top_cleanup_tty() {
    if (( ${_PELAGO_TOP_TTY_ACTIVE:-0} == 1 )); then
      _PELAGO_TOP_TTY_ACTIVE=0
      printf '\033[?7h\033[?25h\033[?1049l'
    fi
  }

  local _top_resized=0
  if (( is_tty == 1 )); then
    _PELAGO_TOP_TTY_ACTIVE=1
    trap '_top_cleanup_tty' EXIT
    trap '_top_cleanup_tty; exit 0' INT TERM
    trap '_top_resized=1' WINCH
    printf '\033[?1049h\033[?25l\033[?7l\033[2J\033[H'
  fi

  _top_render_help_frame() {
    _pelago_top_term_size "${once}"
    local rows="${_TOP_ROWS}" cols="${_TOP_COLS}"

    local title_line="Pelago ${PELAGO_VERSION} Live Monitor — Help  [h/Esc/Enter: back | q: quit]"
    local div_len="${#title_line}"
    (( cols > 0 && div_len > cols )) && div_len="${cols}"

    local help_lines=()
    help_lines+=("${c_bold}${c_cyan}${title_line}${c_rst}")
    help_lines+=("$(printf '%*s' "${div_len}" '' | tr ' ' '=')")
    help_lines+=("")
    help_lines+=("${c_bold}INTERACTIVE KEYS${c_rst}")
    help_lines+=("  h / H / ?     Toggle this help & color legend screen")
    help_lines+=("  r / R         Force immediate refresh")
    help_lines+=("  q / Q         Quit pelago-top")
    help_lines+=("")
    help_lines+=("${c_bold}BAR COLOR LEGEND (Direction & Intensity)${c_rst}")
    help_lines+=("  $(_pelago_top_bar 50 10 "${use_ascii}" "${c_dim}" "")  Idle (< 0.5 MiB/s)")
    help_lines+=("  $(_pelago_top_bar 50 10 "${use_ascii}" "${c_cyan}" "")  Reading (< 150 MiB/s)      $(_pelago_top_bar 50 10 "${use_ascii}" "${c_bcyan}" "")  Fast Read (>= 150 MiB/s)")
    help_lines+=("  $(_pelago_top_bar 50 10 "${use_ascii}" "${c_green}" "")  Writing (< 150 MiB/s)      $(_pelago_top_bar 50 10 "${use_ascii}" "${c_yellow}" "")  Heavy Write (150-300 MiB/s)")
    help_lines+=("  $(_pelago_top_bar 50 10 "${use_ascii}" "${c_bmagenta}" "")  Burst Write (> 300 MiB/s) or heavy Read+Write (low Read+Write = yellow)")
    help_lines+=("  Capacity % text: default (< 80%), ${c_yellow}yellow${c_rst} (80-89%), ${c_red}red${c_rst} (>= 90%)")
    help_lines+=("")
    help_lines+=("${c_bold}SYSTEM I/O VS. RECONCILER I/O${c_rst}")
    help_lines+=("  USAGE (SYS I/O) bar color shows live kernel /proc/diskstats read/write load for each drive (all workloads).")
    help_lines+=("  RECONCILER ACTIVITY & ACTIVE RECONCILER TRANSFERS text rates reflect Pelago reconciler throughput only.")
    help_lines+=("  A colored disk bar while RECONCILER ACTIVITY shows IDLE means external (non-Pelago) disk I/O is active.")
    help_lines+=("")
    help_lines+=("${c_bold}LAYOUT${c_rst}")
    help_lines+=("  Rows never wrap; long filenames are middle-truncated (front...end) and logs fit remaining screen height.")

    _pelago_top_flush_frame "${rows}" "${cols}" "${is_tty}" "${help_lines[@]}"
  }

  _top_render_frame() {
    local now_ts now_ms
    now_ts="$(date +%s)"
    now_ms="$(date +%s%3N 2>/dev/null || true)"
    [[ "${now_ms}" =~ ^[0-9]+$ ]] || now_ms=$(( now_ts * 1000 ))

    _pelago_top_term_size "${once}"
    local rows="${_TOP_ROWS}" cols="${_TOP_COLS}"

    # Read /proc/diskstats once per frame for live system disk I/O bar coloring.
    declare -A cur_dstat_r=()
    declare -A cur_dstat_w=()
    declare -A frame_dev_r_bps=()
    declare -A frame_dev_w_bps=()
    declare -A frame_dev_has_delta=()
    declare -A frame_dev_seen=()
    if [[ "${PELAGO_TEST_MODE:-0}" != "1" && -r /proc/diskstats ]]; then
      local _ds_d _ds_rsec _ds_wsec _ds_rest
      while read -r _ _ _ds_d _ _ _ds_rsec _ _ _ _ds_wsec _ds_rest; do
        [[ -n "${_ds_d}" && "${_ds_rsec}" =~ ^[0-9]+$ && "${_ds_wsec}" =~ ^[0-9]+$ ]] || continue
        cur_dstat_r["${_ds_d}"]=$(( _ds_rsec * 512 ))
        cur_dstat_w["${_ds_d}"]=$(( _ds_wsec * 512 ))
      done < /proc/diskstats
    fi

    _top_sample_dev_io() {
      local mpath="$1"
      _TOP_DEV_R_BPS=0
      _TOP_DEV_W_BPS=0
      _TOP_DEV_HAS_DELTA=0
      [[ "${PELAGO_TEST_MODE:-0}" != "1" && -r /proc/diskstats ]] || return 0
      local src="" dev=""
      src="$(findmnt -rn -T "${mpath}" -o SOURCE 2>/dev/null || true)"
      [[ "${src}" == /dev/* ]] || return 0
      dev="$(readlink -f "${src}" 2>/dev/null || echo "${src}")"
      dev="${dev#/dev/}"
      [[ -n "${dev}" && -n "${cur_dstat_r[${dev}]:-}" ]] || return 0

      if [[ -z "${frame_dev_seen[${dev}]:-}" ]]; then
        frame_dev_seen["${dev}"]=1
        local cr="${cur_dstat_r[${dev}]}" cw="${cur_dstat_w[${dev}]}"
        local prev_ms="${_top_prev_dstat_ms[${dev}]:-0}"
        local sr=0 sw=0 hd=0
        if (( prev_ms > 0 && now_ms > prev_ms )); then
          local dt_ms=$(( now_ms - prev_ms ))
          local dr=$(( cr - ${_top_prev_dstat_r[${dev}]:-0} ))
          local dw=$(( cw - ${_top_prev_dstat_w[${dev}]:-0} ))
          (( dr < 0 )) && dr=0
          (( dw < 0 )) && dw=0
          sr=$(( dr * 1000 / dt_ms ))
          sw=$(( dw * 1000 / dt_ms ))
          (( sr < 524288 )) && sr=0
          (( sw < 524288 )) && sw=0
          hd=1
        fi
        frame_dev_r_bps["${dev}"]="${sr}"
        frame_dev_w_bps["${dev}"]="${sw}"
        frame_dev_has_delta["${dev}"]="${hd}"
        _top_prev_dstat_r["${dev}"]="${cr}"
        _top_prev_dstat_w["${dev}"]="${cw}"
        _top_prev_dstat_ms["${dev}"]="${now_ms}"
      fi

      _TOP_DEV_R_BPS="${frame_dev_r_bps[${dev}]:-0}"
      _TOP_DEV_W_BPS="${frame_dev_w_bps[${dev}]:-0}"
      _TOP_DEV_HAS_DELTA="${frame_dev_has_delta[${dev}]:-0}"
      return 0
    }

    local all_vaults=() sel_vaults=()
    mapfile -t all_vaults < <(pelago_list_vaults)
    local v
    for v in "${all_vaults[@]}"; do
      [[ -n "${v}" ]] || continue
      if [[ -n "${filter_vault}" && "${v}" != "${filter_vault}" ]]; then
        continue
      fi
      if [[ -n "${filter_pool}" ]]; then
        local vp
        vp="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${DISK_POOL:-}"' _ "${PELAGO_CONF_DIR}/${v}.conf")"
        [[ "${vp}" == "${filter_pool}" ]] || continue
      fi
      sel_vaults+=("${v}")
    done
    if [[ -n "${filter_vault}" && ${#sel_vaults[@]} -eq 0 ]]; then
      echo "ERROR: Vault '${filter_vault}' not found." >&2
      return 1
    fi

    local all_pools=() sel_pools=()
    mapfile -t all_pools < <(pelago_list_pools)
    local p
    for p in "${all_pools[@]}"; do
      [[ -n "${p}" ]] || continue
      if [[ -n "${filter_pool}" && "${p}" != "${filter_pool}" ]]; then
        continue
      fi
      if [[ -n "${filter_vault}" ]]; then
        local fv_pool
        fv_pool="$(bash -c 'source "$1" 2>/dev/null; printf "%s" "${DISK_POOL:-}"' _ "${PELAGO_CONF_DIR}/${filter_vault}.conf")"
        [[ "${p}" == "${fv_pool}" ]] || continue
      fi
      sel_pools+=("${p}")
    done

    # Collect active transfers (.rebalance.*/.pelago-meta or orphan .rebalance.*) & vault summaries
    declare -A seen_scan_roots=()
    local active_rows=()
    declare -A disk_act_map=()
    declare -A disk_act_rate=()
    declare -A pool_stage_rec_r=()
    declare -A pool_stage_rec_w=()
    declare -A vault_active_cnt=()
    local log_candidates=()
    local vault_rows=()

    for v in "${sel_vaults[@]}"; do
      pelago_load_vault "${v}" >/dev/null 2>&1 || continue
      local reb_state="idle"
      local svc_unit="pelago-reconcile@${VAULT_NAME}.service"
      local tmr_unit="pelago-reconcile@${VAULT_NAME}.timer"
      if [[ "${PELAGO_TEST_MODE:-0}" != "1" ]] && command -v systemctl >/dev/null 2>&1; then
        local svc_act tmr_act
        svc_act="$(systemctl is-active "${svc_unit}" 2>/dev/null || true)"
        tmr_act="$(systemctl is-active "${tmr_unit}" 2>/dev/null || true)"
        if [[ "${svc_act}" == "active" || "${svc_act}" == "activating" ]]; then
          reb_state="RUNNING"
        elif [[ "${tmr_act}" == "active" ]]; then
          reb_state="timer:active"
        else
          reb_state="timer:${tmr_act:-off}"
        fi
      fi

      local v_log="${STATE_DIR}/rebalance.log"
      [[ -f "${v_log}" ]] && log_candidates+=("${v_log}")

      # Scan branches and mirrors of this vault for active .rebalance.* transfers
      local scan_roots=() sd
      if pelago_scan_rw_branches >/dev/null 2>&1; then
        scan_roots+=("${RW_BRANCHES[@]}")
      else
        shopt -s nullglob
        local dd
        for dd in "${DISK_MOUNT_BASE}"/disk*; do
          [[ -d "${dd}/${BRANCH_SUBDIR}" ]] && scan_roots+=("${dd}/${BRANCH_SUBDIR}")
        done
        shopt -u nullglob
      fi
      local mi
      for (( mi = 0; mi < ${#MIRROR_DESTS[@]}; mi++ )); do
        sd="${MIRROR_DESTS[mi]}"
        if [[ -d "${sd}" ]] && [[ "$(pelago_verify_mirror_target "${MIRROR_ROOTS[mi]}" "${sd}" "${MIRROR_IDS[mi]}" "${MIRROR_REQ_MOUNT[mi]}")" == "ONLINE" ]]; then
          scan_roots+=("${sd}")
        fi
      done
      for sd in "${STAGING_DIRS[@]}"; do
        [[ -d "${sd}" ]] && scan_roots+=("${sd}")
      done

      local r_root st_dir
      for r_root in "${scan_roots[@]}"; do
        [[ -d "${r_root}" && -z "${seen_scan_roots[${r_root}]:-}" ]] || continue
        seen_scan_roots["${r_root}"]=1
        while IFS= read -r -d '' st_dir; do
          local op_tag="COPY" mv_vault="${VAULT_NAME}" src_l="?" dst_l="$(pelago_branch_disk_name "${r_root}")"
          local ut="unit" tot_b=0 start_ep="${now_ts}" urel=""
          if [[ -f "${st_dir}/.pelago-meta" ]]; then
            IFS=$'\t' read -r op_tag mv_vault src_l dst_l ut tot_b start_ep urel < "${st_dir}/.pelago-meta" || true
          else
            urel="$(basename "${st_dir}")"
          fi
          [[ "${tot_b:-}" =~ ^[0-9]+$ ]] || tot_b=0
          [[ "${start_ep:-}" =~ ^[0-9]+$ ]] || start_ep="${now_ts}"

          local cur_b=0
          cur_b="$(find "${st_dir}" -type f -not -name '.pelago-meta' -printf '%s\n' 2>/dev/null | awk 'BEGIN{s=0}{s+=$1}END{printf "%.0f", s}')"
          [[ "${cur_b:-}" =~ ^[0-9]+$ ]] || cur_b=0

          local rate_bps=0
          if [[ -n "${_top_prev_ts[${st_dir}]:-}" ]] && (( now_ts > _top_prev_ts["${st_dir}"] )); then
            local dt=$(( now_ts - _top_prev_ts["${st_dir}"] ))
            local db=$(( cur_b - ${_top_prev_bytes["${st_dir}"]:-0} ))
            (( db >= 0 && dt > 0 )) && rate_bps=$(( db / dt ))
          elif (( now_ts > start_ep && cur_b > 0 )); then
            rate_bps=$(( cur_b / (now_ts - start_ep) ))
          fi
          _top_prev_bytes["${st_dir}"]="${cur_b}"
          _top_prev_ts["${st_dir}"]="${now_ts}"

          local pct=0 eta_str="--"
          if (( tot_b > 0 )); then
            pct=$(( cur_b * 100 / tot_b ))
            (( pct > 100 )) && pct=100
            if (( rate_bps > 0 && cur_b < tot_b )); then
              eta_str="$(_pelago_top_fmt_duration "$(( (tot_b - cur_b) / rate_bps ))")"
            elif (( cur_b >= tot_b )); then
              eta_str="verify"
            fi
          fi

          active_rows+=("${op_tag}"$'\t'"${mv_vault}"$'\t'"${src_l}"$'\t'"${dst_l}"$'\t'"${pct}"$'\t'"${cur_b}"$'\t'"${tot_b}"$'\t'"${rate_bps}"$'\t'"${eta_str}"$'\t'"${urel}")
          vault_active_cnt["${mv_vault}"]=$(( ${vault_active_cnt["${mv_vault}"]:-0} + 1 ))
          if [[ "${dst_l}" == disk* ]]; then
            disk_act_map["${dst_l}"]="<- ${op_tag} (${mv_vault} ${pct}%)"
            disk_act_rate["${dst_l}"]=$(( ${disk_act_rate["${dst_l}"]:-0} + rate_bps ))
          elif [[ "${op_tag}" == "STAGE-BACKFILL" && -n "${DISK_POOL:-}" ]]; then
            pool_stage_rec_w["${DISK_POOL}"]=$(( ${pool_stage_rec_w["${DISK_POOL}"]:-0} + rate_bps ))
          fi
          if [[ "${src_l}" == disk* ]]; then
            disk_act_map["${src_l}"]="-> ${op_tag} (${mv_vault} ${pct}%)"
            disk_act_rate["${src_l}"]=$(( ${disk_act_rate["${src_l}"]:-0} + rate_bps ))
          elif [[ -n "${DISK_POOL:-}" ]]; then
            pool_stage_rec_r["${DISK_POOL}"]=$(( ${pool_stage_rec_r["${DISK_POOL}"]:-0} + rate_bps ))
          fi
        done < <(find "${r_root}" -mindepth 1 -maxdepth 1 -type d \( -name '.rebalance.*' -o -name '.pelago-backfill.*' \) -print0 2>/dev/null)
      done

      # Scan staging queues and incoming .tmp writes for this vault
      local st_q_desc="none" st_q_cnt=0 st_q_bytes=0 st_warm_cnt=0 st_warm_bytes=0 st_bf_cnt=0 tmp_cnt=0 tmp_bytes=0 tmp_rate_tot=0 st_has_warm=0
      if (( ${#STAGING_DIRS[@]} > 0 )); then
        local st_ut st_us st_ur st_i st_mt st_rel
        for (( st_i = 0; st_i < ${#STAGING_DIRS[@]}; st_i++ )); do
          sd="${STAGING_DIRS[st_i]}"
          [[ -d "${sd}" ]] || continue
          if (( STAGING_WARM_ACTIVE == 1 && ${STAGING_TTLS[st_i]:-0} > 0 )); then
            st_has_warm=1
            pelago_stage_catalog_load "${sd}"
            while IFS=$'\t' read -r -d '' st_us st_mt st_rel; do
              [[ -n "${st_rel}" ]] || continue
              if [[ "${STAGE_CAT_ALIVE[${st_rel}]:-0}" == "1" && "${STAGE_CAT_SIZE[${st_rel}]:-}" == "${st_us}" && "${STAGE_CAT_MTIME[${st_rel}]:-}" == "${st_mt}" && -n "${STAGE_CAT_DISKS[${st_rel}]:-}" ]]; then
                st_warm_cnt=$(( st_warm_cnt + 1 ))
                st_warm_bytes=$(( st_warm_bytes + st_us ))
                [[ "${STAGE_CAT_ORIGIN[${st_rel}]:-write}" == "backfill" ]] && st_bf_cnt=$(( st_bf_cnt + 1 ))
              else
                st_q_cnt=$(( st_q_cnt + 1 ))
                st_q_bytes=$(( st_q_bytes + st_us ))
              fi
            done < <(pelago_scan_files_in_root "${sd}")
          else
            while IFS=$'\t' read -r -d '' st_ut st_us st_ur; do
              if [[ "${st_ut}" == "dir" ]] && pelago_dir_has_excluded_files "${sd}/${st_ur}"; then
                continue
              fi
              st_q_cnt=$(( st_q_cnt + 1 ))
              st_q_bytes=$(( st_q_bytes + st_us ))
            done < <(pelago_scan_units_in_root "${sd}")
          fi

          local tf_sz tf_path
          while IFS=$'\t' read -r -d '' tf_sz tf_path; do
            [[ -n "${tf_path}" ]] || continue
            tmp_cnt=$(( tmp_cnt + 1 ))
            tmp_bytes=$(( tmp_bytes + tf_sz ))
            local tr=0
            if [[ -n "${_top_prev_tmp_ts[${tf_path}]:-}" ]] && (( now_ts > _top_prev_tmp_ts["${tf_path}"] )); then
              local tdt=$(( now_ts - _top_prev_tmp_ts["${tf_path}"] ))
              local tdb=$(( tf_sz - ${_top_prev_tmp_bytes["${tf_path}"]:-0} ))
              (( tdb >= 0 && tdt > 0 )) && tr=$(( tdb / tdt ))
            fi
            _top_prev_tmp_bytes["${tf_path}"]="${tf_sz}"
            _top_prev_tmp_ts["${tf_path}"]="${now_ts}"
            tmp_rate_tot=$(( tmp_rate_tot + tr ))
          done < <(find "${sd}" -mindepth 1 \( -name '.scratch' -o -name '.temp' -o -name '.pelago-*' -o -name '.rebalance.*' \) -prune -o -type f -name '*.tmp' -printf '%s\t%p\0' 2>/dev/null)
        done
        if [[ -n "${DISK_POOL:-}" ]]; then
          pool_stage_rec_w["${DISK_POOL}"]=$(( ${pool_stage_rec_w["${DISK_POOL}"]:-0} + tmp_rate_tot ))
        fi
        if (( st_has_warm == 1 )); then
          st_q_desc="pending: ${st_q_cnt} ($(pelago_format_human_bytes "${st_q_bytes}")) | warm: ${st_warm_cnt} ($(pelago_format_human_bytes "${st_warm_bytes}"))"
          (( st_bf_cnt > 0 )) && st_q_desc+=" [${st_bf_cnt} backfill]"
        else
          st_q_desc="ready: ${st_q_cnt} ($(pelago_format_human_bytes "${st_q_bytes}"))"
        fi
        if (( tmp_cnt > 0 )); then
          local tr_s=""
          (( tmp_rate_tot > 0 )) && tr_s=" @ $(_pelago_top_fmt_rate "${tmp_rate_tot}")"
          st_q_desc+=" | writing: ${tmp_cnt} .tmp ($(pelago_format_human_bytes "${tmp_bytes}")${tr_s})"
        fi
      elif (( ${#POOL_STAGING_PATHS[@]} > 0 && POOL_STAGING_ACTIVE == 0 )); then
        st_q_desc="pool-skipped (REPLICATION>1)"
      fi
      if (( ${#MIRROR_DESTS[@]} > 0 )); then
        local m_on=0 m_off=0 m_sync=0 m_warn=0 mi m_v
        for (( mi = 0; mi < ${#MIRROR_DESTS[@]}; mi++ )); do
          pelago_read_mirror_state "${MIRROR_DESTS[mi]}"
          if pelago_mirror_is_syncing "${MIRROR_DESTS[mi]}"; then
            m_sync=$(( m_sync + 1 ))
          else
            m_v="$(pelago_verify_mirror_target "${MIRROR_ROOTS[mi]}" "${MIRROR_DESTS[mi]}" "${MIRROR_IDS[mi]}" "${MIRROR_REQ_MOUNT[mi]}")"
            if [[ "${m_v}" == "ONLINE" ]]; then
              if [[ "${MIR_ST_STATUS}" == "DEGRADED-HOLD" || "${MIR_ST_STATUS}" == "ERROR" ]]; then
                m_warn=$(( m_warn + 1 ))
              else
                m_on=$(( m_on + 1 ))
              fi
            elif [[ "${m_v}" == "OFFLINE" ]]; then
              m_off=$(( m_off + 1 ))
            else
              m_warn=$(( m_warn + 1 ))
            fi
          fi
        done
        local m_parts=()
        (( m_sync > 0 )) && m_parts+=("${m_sync} SYNC")
        (( m_on > 0 )) && m_parts+=("${m_on} ON")
        (( m_off > 0 )) && m_parts+=("${m_off} OFF")
        (( m_warn > 0 )) && m_parts+=("${m_warn} WARN")
        local m_j="" mp_x
        for mp_x in "${m_parts[@]}"; do m_j="${m_j:+${m_j}/}${mp_x}"; done
        if [[ "${st_q_desc}" == "none" ]]; then
          st_q_desc="mirrors: ${m_j}"
        else
          st_q_desc+=" | mirrors: ${m_j}"
        fi
      fi

      local v_act_str="${reb_state}"
      if (( ${vault_active_cnt["${VAULT_NAME}"]:-0} > 0 )); then
        v_act_str="ACTIVE (${vault_active_cnt["${VAULT_NAME}"]} worker(s))"
      fi
      vault_rows+=("${VAULT_NAME}"$'\t'"${DISK_POOL:-standalone}"$'\t'"${REPLICATION}"$'\t'"${REBALANCE_PRIORITY}"$'\t'"${BALANCE_STRATEGY}"$'\t'"${v_act_str}"$'\t'"${st_q_desc}")
    done

    local hdr_lines=() body_lines=() log_lines=()
    local title_line="Pelago ${PELAGO_VERSION} Live Monitor — $(hostname 2>/dev/null || echo host) — $(date '+%Y-%m-%d %H:%M:%S')"
    if (( once == 1 )); then
      title_line+=" [snapshot]"
    else
      title_line+=" [${interval}s | h:help r:refresh q:quit]"
    fi
    local div_len="${#title_line}"
    (( cols > 0 && div_len > cols )) && div_len="${cols}"
    hdr_lines+=("${c_bold}${c_cyan}${title_line}${c_rst}")
    hdr_lines+=("$(printf '%*s' "${div_len}" '' | tr ' ' '=')")

    # 1. Pools & Drive Health
    if (( ${#sel_pools[@]} > 0 )); then
      for p in "${sel_pools[@]}"; do
        pelago_load_pool "${p}" >/dev/null 2>&1 || continue
        pelago_calc_pool_reapable "${POOL_NAME}"

        local pool_raw_free=0 pool_total=0 entry slot mdir dline dtot dfree
        for entry in "${VAULT_DISKS[@]}"; do
          slot="${entry%%:*}"
          mdir="${DISK_MOUNT_BASE}/disk${slot}"
          if findmnt -rn "${mdir}" >/dev/null 2>&1 || [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
            dline="$(pelago_branch_or_disk_df_bytes "${mdir}")"
            dtot="${dline%% *}"
            dfree="${dline##* }"
            pool_total=$(( pool_total + dtot ))
            pool_raw_free=$(( pool_raw_free + dfree ))
          fi
        done

        local pool_hdr="${c_bold}POOL ${POOL_NAME}${c_rst} (${DISK_MOUNT_BASE})  raw free: $(pelago_format_human_bytes "${pool_raw_free}") / $(pelago_format_human_bytes "${pool_total}")"
        if (( POOL_REAPABLE_TOTAL_BYTES > 0 )); then
          local pool_eff=$(( pool_raw_free + POOL_REAPABLE_TOTAL_BYTES ))
          pool_hdr+="  |  ${c_green}Eff. Free: $(pelago_format_human_bytes "${pool_eff}")${c_rst} (+$(pelago_format_human_bytes "${POOL_REAPABLE_TOTAL_BYTES}") reapable, ${POOL_REAPABLE_TOTAL_FILES} files in ${POOL_REAPABLE_VAULTS[*]})"
        fi
        body_lines+=("")
        body_lines+=("${pool_hdr}")

        if (( ${#POOL_STAGING_PATHS[@]} > 0 )); then
          local ps_e s_df st_t st_f st_pct=0 st_r st_w st_fcol st_pcol st_meta
          for ps_e in "${POOL_STAGING_PATHS[@]}"; do
            pelago_split_stage_entry "${ps_e}" || continue
            if [[ -d "${PELAGO_STAGE_PATH}" ]]; then
              s_df="$(pelago_staging_df_bytes "${PELAGO_STAGE_PATH}" "${PELAGO_STAGE_PATH}")"
              st_t="${s_df%% *}"
              st_f="${s_df##* }"
              st_pct=0
              (( st_t > 0 )) && st_pct=$(( (st_t - st_f) * 100 / st_t ))
              _top_sample_dev_io "${PELAGO_STAGE_PATH}"
              if (( _TOP_DEV_HAS_DELTA == 1 )); then
                st_r="${_TOP_DEV_R_BPS}"
                st_w="${_TOP_DEV_W_BPS}"
              else
                st_r="${pool_stage_rec_r[${POOL_NAME}]:-0}"
                st_w="${pool_stage_rec_w[${POOL_NAME}]:-0}"
              fi
              st_fcol="$(_pelago_top_io_color "${st_r}" "${st_w}")"
              st_pcol="$(_pelago_top_pct_color "${st_pct}")"
              st_meta="pool ttl=${PELAGO_STAGE_TTL_RAW}"
              [[ -n "${PELAGO_STAGE_MINFREE_RAW}" ]] && st_meta+=" min=${PELAGO_STAGE_MINFREE_RAW}"
              [[ -n "${PELAGO_STAGE_HIGH_WATER_PCT}" ]] && st_meta+=" hw=${PELAGO_STAGE_HIGH_WATER_PCT}%"
              [[ -n "${PELAGO_STAGE_LOW_WATER_PCT}" ]] && st_meta+=" lw=${PELAGO_STAGE_LOW_WATER_PCT}%"
              [[ -n "${PELAGO_STAGE_BACKFILL_RAW}" ]] && st_meta+=" bf=${PELAGO_STAGE_BACKFILL_RAW}"
              [[ -n "${PELAGO_STAGE_BACKFILL_PCT}" ]] && st_meta+="@${PELAGO_STAGE_BACKFILL_PCT}%"
              body_lines+=("  Staging  ${PELAGO_STAGE_PATH}  $(_pelago_top_bar "${st_pct}" 10 "${use_ascii}" "${st_fcol}" "${st_pcol}")  $(pelago_format_human_bytes "${st_f}") free / $(pelago_format_human_bytes "${st_t}") total (${st_meta})")
            fi
          done
        fi
        if (( ${#POOL_MIRROR_PATHS[@]} > 0 )); then
          local pm_e pm_st pm_tags m_df mt_t mt_f mt_pct=0 m_fcol m_pcol
          for pm_e in "${POOL_MIRROR_PATHS[@]}"; do
            pelago_split_mirror_entry "${pm_e}" || continue
            pm_st="$(pelago_verify_mirror_target "${PELAGO_MIRROR_PATH}" "${PELAGO_MIRROR_PATH}" "${PELAGO_MIRROR_ID}" "${PELAGO_MIRROR_REQ_MOUNT}")"
            pm_tags="mode=${PELAGO_MIRROR_MODE}"
            (( PELAGO_MIRROR_TRANSIENT == 1 )) && pm_tags="${pm_tags}, transient"
            if [[ "${pm_st}" == "ONLINE" ]]; then
              m_df="$(pelago_branch_or_disk_df_bytes "${PELAGO_MIRROR_PATH}")"
              mt_t="${m_df%% *}"
              mt_f="${m_df##* }"
              mt_pct=0
              (( mt_t > 0 )) && mt_pct=$(( (mt_t - mt_f) * 100 / mt_t ))
              _top_sample_dev_io "${PELAGO_MIRROR_PATH}"
              m_fcol="$(_pelago_top_io_color "${_TOP_DEV_R_BPS}" "${_TOP_DEV_W_BPS}")"
              m_pcol="$(_pelago_top_pct_color "${mt_pct}")"
              body_lines+=("  Mirror   ${PELAGO_MIRROR_PATH}  $(_pelago_top_bar "${mt_pct}" 10 "${use_ascii}" "${m_fcol}" "${m_pcol}")  $(pelago_format_human_bytes "${mt_f}") free / $(pelago_format_human_bytes "${mt_t}") total (${pm_tags})")
            elif [[ "${pm_st}" == "WRONG-TARGET" ]]; then
              body_lines+=("  Mirror   ${PELAGO_MIRROR_PATH}  ${c_red}WRONG-TARGET${c_rst} (sentinel mismatch; ${pm_tags})")
            else
              body_lines+=("  Mirror   ${PELAGO_MIRROR_PATH}  ${c_dim}OFFLINE${c_rst} (${pm_tags})")
            fi
          done
        fi

        body_lines+=("  $(printf '%-8s  %-13s  %-17s  %-23s  %-25s  %s' 'DISK' 'STATE' 'USAGE (SYS I/O)' 'RAW FREE / TOTAL' 'EFF. FREE (+REAPABLE)' 'RECONCILER ACTIVITY')")
        for entry in "${VAULT_DISKS[@]}"; do
          slot="${entry%%:*}"
          mdir="${DISK_MOUNT_BASE}/disk${slot}"
          local tag="ONLINE(=RW)" tag_col="${c_green}" s
          for s in "${CORDONED_DISKS[@]}"; do [[ "${s}" == "${slot}" ]] && { tag="CORDON(=NC)"; tag_col="${c_red}"; }; done
          for s in "${DRAINED_DISKS[@]}"; do [[ "${s}" == "${slot}" ]] && { tag="DRAIN(=RO)"; tag_col="${c_yellow}"; }; done
          for s in "${REMOVING_DISKS[@]}"; do [[ "${s}" == "${slot}" ]] && { tag="REMOVE(=RO)"; tag_col="${c_yellow}"; }; done

          local dn="disk${slot}"
          local act="${disk_act_map[${dn}]:-IDLE}"
          local rec_bps="${disk_act_rate[${dn}]:-0}"
          local act_col="${c_dim}"
          if [[ "${act}" != "IDLE" ]]; then
            act_col="${c_yellow}"
            (( rec_bps > 0 )) && act+=" $(_pelago_top_fmt_rate "${rec_bps}")"
          fi

          if findmnt -rn "${mdir}" >/dev/null 2>&1 || [[ "${PELAGO_TEST_MODE:-0}" == "1" ]]; then
            dline="$(pelago_branch_or_disk_df_bytes "${mdir}")"
            dtot="${dline%% *}"
            dfree="${dline##* }"
            local dpct=0
            (( dtot > 0 )) && dpct=$(( (dtot - dfree) * 100 / dtot ))
            local raw_col eff_col="-"
            raw_col="$(pelago_format_human_bytes "${dfree}") / $(pelago_format_human_bytes "${dtot}")"
            local dr_b="${POOL_DISK_REAPABLE_BYTES[${dn}]:-0}"
            if (( dr_b > 0 )); then
              eff_col="$(pelago_format_human_bytes "$(( dfree + dr_b ))") (+$(pelago_format_human_bytes "${dr_b}"))"
            fi
            _top_sample_dev_io "${mdir}"
            local d_fcol d_pcol
            d_fcol="$(_pelago_top_io_color "${_TOP_DEV_R_BPS}" "${_TOP_DEV_W_BPS}")"
            d_pcol="$(_pelago_top_pct_color "${dpct}")"
            body_lines+=("  $(printf '%-8s' "${dn}")  ${tag_col}$(printf '%-13s' "${tag}")${c_rst}  $(_pelago_top_bar "${dpct}" 10 "${use_ascii}" "${d_fcol}" "${d_pcol}")  $(printf '%-23s' "${raw_col}")  $(printf '%-25s' "${eff_col}")  ${act_col}${act}${c_rst}")
          else
            body_lines+=("  $(printf '%-8s' "${dn}")  ${c_red}$(printf '%-13s' 'OFFLINE')${c_rst}  $(printf '%-17s' '-')  $(printf '%-23s' '-')  $(printf '%-25s' '-')  ${act_col}${act}${c_rst}")
          fi
        done
      done
    fi

    # 2. Vaults & Staging Queues
    body_lines+=("")
    body_lines+=("${c_bold}VAULTS & STAGING QUEUES${c_rst}")
    if (( ${#vault_rows[@]} == 0 )); then
      body_lines+=("  (no matching vaults configured)")
    else
      body_lines+=("  $(printf '%-10s  %-8s  %4s  %4s  %-14s  %-22s  %s' 'VAULT' 'POOL' 'REPL' 'PRIO' 'STRATEGY' 'RECONCILER' 'STAGING / INCOMING')")
      local vr vo_v vo_p vo_r vo_pr vo_s vo_rec vo_st
      for vr in "${vault_rows[@]}"; do
        IFS=$'\t' read -r vo_v vo_p vo_r vo_pr vo_s vo_rec vo_st <<< "${vr}"
        local rec_col="${c_dim}"
        [[ "${vo_rec}" == ACTIVE* || "${vo_rec}" == RUNNING ]] && rec_col="${c_yellow}"
        [[ "${vo_rec}" == timer:active ]] && rec_col="${c_green}"
        body_lines+=("  $(printf '%-10s  %-8s  %4s  %4s  %-14s' "${vo_v}" "${vo_p}" "${vo_r}" "${vo_pr}" "${vo_s}")  ${rec_col}$(printf '%-22s' "${vo_rec}")${c_rst}  ${vo_st}")
      done
    fi

    # 3. Active Reconciler Transfers
    body_lines+=("")
    body_lines+=("${c_bold}ACTIVE RECONCILER TRANSFERS${c_rst}")
    if (( ${#active_rows[@]} == 0 )); then
      body_lines+=("  ${c_dim}(no active reconciler transfers in flight)${c_rst}")
    else
      # Compute per-column widths across active rows so every column aligns without dead padding.
      local op_w=11 v_w=5 s_w=4 d_w=6 cur_w=5 tot_w=5 rate_w=2 eta_w=6
      local ar a_op a_v a_s a_d a_pct a_cur a_tot a_rate a_eta a_u
      local cur_h tot_h rate_h disp_eta
      for ar in "${active_rows[@]}"; do
        IFS=$'\t' read -r a_op a_v a_s a_d a_pct a_cur a_tot a_rate a_eta a_u <<< "${ar}"
        cur_h="$(pelago_format_human_bytes "${a_cur}")"
        tot_h="$(pelago_format_human_bytes "${a_tot}")"
        rate_h="$(_pelago_top_fmt_rate "${a_rate}")"
        disp_eta="${a_eta}"
        [[ "${disp_eta}" == "verifying" ]] && disp_eta="verify"
        (( ${#a_op} + 2 > op_w )) && op_w=$(( ${#a_op} + 2 ))
        (( ${#a_v} > v_w )) && v_w="${#a_v}"
        (( ${#a_s} > s_w )) && s_w="${#a_s}"
        (( ${#a_d} > d_w )) && d_w="${#a_d}"
        (( ${#cur_h} > cur_w )) && cur_w="${#cur_h}"
        (( ${#tot_h} > tot_w )) && tot_w="${#tot_h}"
        (( ${#rate_h} > rate_w )) && rate_w="${#rate_h}"
        (( ${#disp_eta} + 4 > eta_w )) && eta_w=$(( ${#disp_eta} + 4 ))
      done

      local op_pad bar_col bar_str prog_str rate_str eta_str row_prefix disp_u max_u
      for ar in "${active_rows[@]}"; do
        IFS=$'\t' read -r a_op a_v a_s a_d a_pct a_cur a_tot a_rate a_eta a_u <<< "${ar}"
        cur_h="$(pelago_format_human_bytes "${a_cur}")"
        tot_h="$(pelago_format_human_bytes "${a_tot}")"
        rate_h="$(_pelago_top_fmt_rate "${a_rate}")"
        disp_eta="${a_eta}"
        [[ "${disp_eta}" == "verifying" ]] && disp_eta="verify"

        printf -v op_pad "%-${op_w}s" "[${a_op}]"
        bar_col="$(_pelago_top_io_color 0 "${a_rate}")"
        bar_str="$(_pelago_top_bar "${a_pct}" 12 "${use_ascii}" "${bar_col}" "")"
        printf -v prog_str "%${cur_w}s / %-${tot_w}s" "${cur_h}" "${tot_h}"
        printf -v rate_str "%${rate_w}s" "${rate_h}"
        printf -v eta_str "%-${eta_w}s" "ETA ${disp_eta}"
        row_prefix="  ${c_yellow}${op_pad}${c_rst} $(printf "%-${v_w}s" "${a_v}") $(printf "%-${s_w}s -> %-${d_w}s" "${a_s}" "${a_d}") ${bar_str} ${prog_str} ${rate_str} ${eta_str}  "

        if (( cols > 0 )); then
          _pelago_top_vis_len "${row_prefix}"
          max_u=$(( cols - _TOP_VIS_LEN ))
          if (( max_u >= 7 )); then
            disp_u="$(_pelago_top_middle_trunc "${a_u}" "${max_u}")"
            body_lines+=("${row_prefix}${disp_u}")
          elif (( max_u >= 1 )); then
            body_lines+=("${row_prefix}${a_u:0:max_u}")
          else
            body_lines+=("${row_prefix%  }")
          fi
        else
          body_lines+=("${row_prefix}${a_u}")
        fi
      done
    fi

    # 4. Recent Reconciler Log Events (sized dynamically to remaining terminal height)
    local max_logs=6 show_logs=1
    if (( rows > 0 )); then
      local used=$(( ${#hdr_lines[@]} + ${#body_lines[@]} ))
      local rem=$(( rows - used ))
      if (( rem >= 3 )); then
        max_logs=$(( rem - 2 ))
      else
        show_logs=0
      fi
    fi

    if (( show_logs == 1 )); then
      log_lines+=("")
      log_lines+=("${c_bold}RECENT RECONCILER LOGS${c_rst}")
      if (( ${#log_candidates[@]} > 0 )); then
        local fetch_n=$(( max_logs > 6 ? max_logs : 6 ))
        local recent_lines=""
        recent_lines="$(tail -q -n "${fetch_n}" "${log_candidates[@]}" 2>/dev/null | grep -E '^\[[0-9]{4}-' | sort | tail -n "${max_logs}" || true)"
        if [[ -n "${recent_lines}" ]]; then
          local rl max_log=0
          (( cols > 2 )) && max_log=$(( cols - 2 ))
          while IFS= read -r rl; do
            (( max_log > 0 )) && rl="$(_pelago_top_fit_log "${rl}" "${max_log}")"
            log_lines+=("  ${c_dim}${rl}${c_rst}")
          done <<< "${recent_lines}"
        else
          log_lines+=("  ${c_dim}(no recent log events)${c_rst}")
        fi
      else
        log_lines+=("  ${c_dim}(no reconcile logs found)${c_rst}")
      fi
    fi

    local frame_lines=("${hdr_lines[@]}" "${body_lines[@]}" "${log_lines[@]}")
    _pelago_top_flush_frame "${rows}" "${cols}" "${is_tty}" "${frame_lines[@]}"
  }

  local show_help=0
  while true; do
    _top_resized=0
    if (( show_help == 1 )); then
      _top_render_help_frame || return 1
    else
      _top_render_frame || return 1
    fi
    if (( once == 1 )); then
      break
    fi
    local key="" read_rc=0
    if [[ -t 0 ]]; then
      IFS= read -rsn1 -t "${interval}" key 2>/dev/null || read_rc=$?
    else
      sleep "${interval}"
      read_rc=142
    fi
    if (( _top_resized == 1 )); then
      continue
    fi
    case "${key}" in
      q|Q) break ;;
      h|H|\?) show_help=$(( 1 - show_help )) ;;
      r|R) continue ;;
      $'\033')
        read -rsn2 -t 0.02 _ 2>/dev/null || true
        if (( show_help == 1 )); then
          show_help=0
        fi
        ;;
      ' ')
        if (( show_help == 1 )); then
          show_help=0
        fi
        ;;
      '')
        if (( show_help == 1 && read_rc == 0 )); then
          show_help=0
        fi
        ;;
    esac
  done
  _top_cleanup_tty
  if (( is_tty == 1 )); then
    trap - EXIT INT TERM WINCH
  fi
  return 0
}
