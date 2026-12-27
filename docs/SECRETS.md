# Secrets: SOPS + age (the whole design)

Secrets live IN git, encrypted. No password manager to log into, no server,
no TOTP. The "vault" is a keyfile that already exists on each machine.

## Setup (per node, 2 commands)
```sh
age-keygen -o ~/.config/sops/age/keys.txt   # private key never leaves the box
# send the public key to whoever manages the repo; they add it to .sops.yaml
```

## Use
```sh
export SOPS_AGE_KEY_FILE=~/.config/sops/age/keys.txt
sops secrets/example.enc.yaml        # opens $EDITOR, re-encrypts on save
sops -d secrets/example.enc.yaml     # read
```

Per-node keys mean one compromised machine != all secrets.

## This repo ships a working demo
`secrets/example.enc.yaml` is encrypted with this throwaway key (public in
`.sops.yaml`). Decrypt it yourself right now:

```sh
export SOPS_AGE_KEY="AGE-SECRET-KEY-PQ-1JHVCUQFM9JTT6XCT5FKP6FKL5EV7CKR54C9E7ZY9Q68Z3WP7AH0S3N2FFN"
sops -d secrets/example.enc.yaml
```

That's the entire onboarding a new homefleet user does with secrets: generate
key, decrypt demo, swap in their own. Nothing to install server-side.
