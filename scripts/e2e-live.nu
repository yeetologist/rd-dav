#!/usr/bin/env nu
# Live E2E smoke test for a running rd-dav instance (and optional rclone mount).

def main [
    --url (-u): string = "http://127.0.0.1:9999" # rd-dav base URL
    --mount (-m): string = ""                    # Optional rclone mount root (e.g. X: or ~/mnt/realdebrid)
    --decode-secs: int = 2                       # Seconds of video to decode via ffmpeg/mpv
] {
    print $"(ansi cyan)=== rd-dav Live E2E Smoke Test ===(ansi reset)"

    print "[1/6] Checking /health & /http/version.txt..."
    let health = (http get --max-time 5sec $"($url)/health" | str trim)
    if $health != "ok" { error make { msg: $"Unexpected /health: ($health)" } }
    let ver = (http get --max-time 5sec $"($url)/http/version.txt" | str trim)
    print $"  OK: ($ver)"

    print "[2/6] Checking /status..."
    let status = (http get --max-time 5sec $"($url)/status")
    print $"  providers=($status.providers | str join ',') torrents=($status.torrents) links=($status.links) cached=($status.cached_links) cooldowns=($status.starved_cooldowns)"
    if $status.torrents == 0 and $status.links == 0 {
        error make { msg: "No torrents or links loaded yet" }
    }

    print "[3/6] Checking /dav/ and /infuse/ PROPFIND..."
    let dav_code = (^curl -s -o (if $nu.os-info.name == "windows" { "NUL" } else { "/dev/null" }) -w "%{http_code}" -X PROPFIND -H "Depth: 1" $"($url)/dav/" | str trim)
    let inf_code = (^curl -s -o (if $nu.os-info.name == "windows" { "NUL" } else { "/dev/null" }) -w "%{http_code}" -X PROPFIND -H "Depth: 1" $"($url)/infuse/" | str trim)
    if $dav_code != "207" or $inf_code != "207" {
        error make { msg: $"PROPFIND failed: /dav/=($dav_code) /infuse/=($inf_code)" }
    }
    print $"  OK: /dav/=($dav_code), /infuse/=($inf_code)"

    if ($mount | is-empty) {
        print "[4/6] Skipping mount checks (pass --mount X: to enable)"
        print $"(ansi green)=== LIVE E2E PASSED (HTTP-only) ===(ansi reset)"
        return
    }

    print $"[4/6] Checking mount root ($mount)..."
    let root_dirs = (ls $mount | get name | each { |p| $p | path basename })
    for expected in ["torrents", "links", "anime", "shows", "movies"] {
        if not ($expected in $root_dirs) {
            error make { msg: $"Missing root dir ($expected) in ($mount)" }
        }
    }
    print $"  OK: ($root_dirs | str join ', ')"

    print "[5/6] Finding a playable video under torrents/..."
    let torrents_root = ($mount | path join "torrents")
    let folders = (ls $torrents_root | where type == "dir" | get name)
    mut sample_file = ""
    for f in $folders {
        let vids = (try { ls $f | where type == "file" | where { |x| ($x.name | str lowercase) =~ '\.(mp4|mkv|avi|mov|webm)$' } } catch { [] })
        if ($vids | is-not-empty) {
            $sample_file = ($vids | first | get name)
            break
        }
    }
    if ($sample_file | is-empty) {
        error make { msg: "No video file found under mount torrents/" }
    }
    print $"  Selected: ($sample_file | path basename)"

    print $"[6/6] Decoding ($decode_secs)s of video..."
    let rel = ($sample_file | str replace $mount "" | str replace --all '\' '/' | str trim --left --char '/')
    let strm_path = ($rel | split row '/' | each { |s| $s | url encode } | str join '/')
    let strm_url = (http get --max-time 5sec $"($url)/strm-file/($strm_path).strm" | str trim)
    let head_code = (^curl -s -I -o (if $nu.os-info.name == "windows" { "NUL" } else { "/dev/null" }) -w "%{http_code}" $strm_url | str trim)
    if $head_code != "200" { error make { msg: $"STRM HEAD returned ($head_code)" } }
    print $"  STRM HEAD OK ($head_code)"

    if (which ffmpeg | is-not-empty) {
        let res = (^ffmpeg -v error -t $decode_secs -i $sample_file -f null - | complete)
        if $res.exit_code != 0 { error make { msg: $"ffmpeg decode failed: ($res.stderr)" } }
        print "  ffmpeg decode OK"
    } else if (which mpv | is-not-empty) {
        let res = (^mpv --no-config --keep-open=no --idle=no --vo=null --ao=null $"--length=($decode_secs)" --msg-level=all=error $sample_file | complete)
        if $res.exit_code != 0 { error make { msg: $"mpv decode failed: ($res.stderr)" } }
        print "  mpv decode OK"
    } else {
        error make { msg: "Neither ffmpeg nor mpv found on PATH" }
    }

    print $"(ansi green)=== LIVE E2E PASSED ===(ansi reset)"
}
