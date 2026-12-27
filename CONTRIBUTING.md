# Contributing

Bug reports, questions and pull requests are welcome. For a larger change, open an issue first. This provider follows the rules of [ectobase](https://ectobase.dev/contribute/), and this is the short version. [Contribute](https://ceph.ectobase.dev/contribute/) has what is different here.

## Set up and test

You need Linux on x86-64 and [Nix](https://nixos.org/download/) with flakes. The development shell has every tool:

```sh
nix develop
make build lint test
make ci                  # lists what CI runs
make ci GROUP=unit       # runs one group of it
```

A change has its tests, the docs it affects and the files that are generated from it (`make generated`).

## Commit

The title of a pull request is a [Conventional Commit](https://www.conventionalcommits.org/), such as `fix(volumeplugin): wait for a flush that Ceph answers late`. The squash merge makes it the subject of the one commit on `main`, and the changelog comes from it.

Sign off every commit with `git commit -s`. With it you certify the [Developer Certificate of Origin](https://developercertificate.org/): you wrote the change or may submit it under the project's licence. The sign-off names the author of the commit and is its only trailer. `git rebase --signoff origin/main` signs off a whole branch.

Sign every commit with a GPG or SSH key that your GitHub account has as a signing key. [Conventions](https://ectobase.dev/contribute/conventions/#signed-commits) has the settings.

You may write a change with the help of an AI tool. The person who signs it off answers for it, like for any other change.

## Open a pull request

A draft runs only the linters. Mark it ready for review to run everything. Report a vulnerability [privately](SECURITY.md), not in an issue.

## Licence

This repository is licensed under the [Apache License 2.0](LICENSE), and so is every contribution.
