#!/bin/sh
# Makes the certificates of this folder: a throwaway authority, whose key is not kept, and three certificates for
# localhost and only.example: one that has expired, one that is not valid yet, and one that is valid until 2046.
set -e
here=$(cd "$(dirname "$0")" && pwd)
cd "$(mktemp -d)"
key="ec -pkeyopt ec_paramgen_curve:P-256 -nodes"
openssl req -x509 -newkey $key -keyout ca.key -out ca.pem -days 7300 -subj "/CN=pipecat test CA"
openssl req -newkey $key -keyout leaf.key -out leaf.csr -subj "/CN=localhost"
printf 'subjectAltName=DNS:localhost,DNS:only.example\nbasicConstraints=CA:FALSE\n' > ext
printf '[ca]\ndefault_ca=c\n[c]\ndatabase=index\nserial=serial\nnew_certs_dir=.\ndefault_md=sha256\npolicy=p\nunique_subject=no\n[p]\ncommonName=supplied\n' > ca.cnf
: > index
echo 01 > serial
sign() { openssl ca -batch -config ca.cnf -cert ca.pem -keyfile ca.key -in leaf.csr -out "$1.pem" -notext -extfile ext -startdate "$2" -enddate "$3"; }
sign expired 20200101000000Z 20210101000000Z
sign early 20900101000000Z 20950101000000Z
sign valid 20250101000000Z 20460101000000Z
cp ca.pem leaf.key expired.pem early.pem valid.pem "$here"
