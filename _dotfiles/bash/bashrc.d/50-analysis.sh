# ~/.bashrc.d/50-analysis.sh - Text & stream data analysis helpers

# Extract field $1 (default 1) using delimiter $2 (default whitespace)
field() {
    local col="${1:-1}"
    local delim="${2:- }"
    awk -F "$delim" -v c="$col" '{ print $c }'
}

# Frequency count sorted ascending
freq() {
    sort | uniq -c | sort -n
}

# Print missing integer ranges from sorted/streamed numbers
gaps() {
    awk 'NR == 1 { p = $1; next } $1 > p + 1 { printf "%d-%d\n", p + 1, $1 - 1 } { p = $1 }'
}

# Sum numeric values in field $1 (default 1)
total() {
    local col="${1:-1}"
    local delim="${2:- }"
    awk -F "$delim" -v c="$col" '
        $c ~ /^-?[0-9]+(\.[0-9]+)?$/ { sum += $c }
        END { print sum + 0 }
    '
}

# Average numeric values in field $1 (default 1)
avg() {
    local col="${1:-1}"
    local delim="${2:- }"
    awk -F "$delim" -v c="$col" '
        $c ~ /^-?[0-9]+(\.[0-9]+)?$/ { sum += $c; count++ }
        END { if (count > 0) print sum / count; else print 0 }
    '
}

# Minimum numeric value in field $1 (default 1)
min() {
    local col="${1:-1}"
    local delim="${2:- }"
    awk -F "$delim" -v c="$col" '
        $c ~ /^-?[0-9]+(\.[0-9]+)?$/ {
            if (!seen || $c < val) { val = $c; seen = 1 }
        }
        END { if (seen) print val }
    '
}

# Maximum numeric value in field $1 (default 1)
max() {
    local col="${1:-1}"
    local delim="${2:- }"
    awk -F "$delim" -v c="$col" '
        $c ~ /^-?[0-9]+(\.[0-9]+)?$/ {
            if (!seen || $c > val) { val = $c; seen = 1 }
        }
        END { if (seen) print val }
    '
}

# Summary stats (count, min, max, sum, avg) for field $1 (default 1)
summarize() {
    local col="${1:-1}"
    local delim="${2:- }"
    awk -F "$delim" -v c="$col" '
        $c ~ /^-?[0-9]+(\.[0-9]+)?$/ {
            v = $c + 0
            if (!seen) { min_v = max_v = v; seen = 1 }
            if (v < min_v) min_v = v
            if (v > max_v) max_v = v
            sum += v
            n++
        }
        END {
            printf "lines\t%d\n", n + 0
            if (n > 0) {
                printf "min\t%g\n", min_v
                printf "max\t%g\n", max_v
                printf "sum\t%g\n", sum
                printf "avg\t%g\n", sum / n
            }
        }
    '
}

# Insert thousands commas into integer sequences
commas() {
    sed -E ':a; s/([0-9])([0-9]{3})([^0-9]|$)/\1,\2\3/; ta'
}
