# Managed by `smoo monorepo`. Repo-owned configuration belongs in devenv.nix,
# which imports this module:
#
#   imports = [./devenv.smoo.nix];
#
# This is the SmoothBricks shell contract — the wiring that pairs with the other
# managed files (tooling/direnv/repo-path, setup-environment.ts, the CI actions)
# and must stay identical across repositories. `enterShell` is `types.lines`, so
# this module's prologue and epilogue merge around whatever devenv.nix adds:
# mkBefore establishes the workspace root, PATH, and toolchain before any
# project step runs, and mkAfter restores the caller's directory last.
#
# Every explanation lives out here in Nix comments. Hook bodies are exported as
# shell text, so a comment inside one becomes part of an environment variable.
{
  config,
  inputs,
  lib,
  pkgs,
  ...
}: let
  # The nixpkgs the Go (and Node 26) pin below comes from: an optional
  # `nixpkgs-go` input when the repository's main nixpkgs does not yet ship
  # the Go patch ttsc vendors, else the shell's own `pkgs` (avoiding a second
  # nixpkgs evaluation).
  goPkgs =
    if inputs ? nixpkgs-go
    then import inputs.nixpkgs-go {inherit (pkgs.stdenv.hostPlatform) system;}
    else pkgs;

  # The native TypeScript compiler that typecheck, emit and the ttsc plugin
  # hosts all run, built from one pinned source revision. Inferred `typecheck`
  # and `typecheck-tests` run it directly via SMOO_TYPECHECK_TSC (keyed on
  # this store path, so a revision bump is a cache miss), while `ttsc` runs it
  # as TTSC_TSGO_BINARY and compiles its plugin hosts against the same source
  # via TTSC_TSGO_SOURCE.
  #
  # The revision is vizanto/TypeScript feat/batch-gc-on-v7.1.2 (e49c9797c9),
  # matching TypeScript 7.1.2 so typecheck, emit, and ttsc plugin hosts all
  # compile against the exact same compiler source.
  # The source also provides `internal/batch`, the collector pacing of a batch
  # compilation, which ttsc's one-shot plugin hosts call so a host paces the
  # collector as `tsc` does. Its Go module (tsc/, Go 1.27) builds with
  # goPkgs.go_1_27
  # inside this derivation, the same Go the shell provides because ttsc vendors
  # that line. The sparse checkout keeps the ~61k test baselines out of the
  # store, and GOWORK=off keeps the repository's go.work (tools/) out of the
  # module build.
  typecheckTsc = goPkgs.buildGo127Module {
    pname = "tsc";
    version = "7.1.2-e49c9797";
    src = pkgs.fetchFromGitHub {
      owner = "vizanto";
      repo = "TypeScript";
      rev = "e49c9797c9a3a860571c8b9c5609a070c82ffe0d";
      sparseCheckout = ["tsc/cmd" "tsc/internal"];
      hash = "sha256-AGLMbPIr0fhuLOguWWZFMjhERzUsVRXb+09GKmfHNCA=";
    };
    modRoot = "tsc";
    subPackages = ["cmd/tsc"];
    vendorHash = "sha256-uOK8ZM6oSDhUNXRIoz49zntm6r9A4PUjyNw3bJvYCoA=";
    env = {
      CGO_ENABLED = "0";
      GOWORK = "off";
    };
    ldflags = ["-s" "-w"];
    # Upstream's tests run against the full checkout's baselines, which the
    # sparse source omits; the revision is the tested artifact.
    doCheck = false;
  };

  # Expose the compiler's Go module directory (holding go.mod) at `profile/tsc`
  # from the same `typecheckTsc.src`, so ttsc-env.sh names both the binary and
  # its source by checkout profile path in shells and in git hooks alike.
  typecheckTscSource = pkgs.runCommandLocal "tsc-source-${typecheckTsc.version}" {} ''
    mkdir -p "$out"
    ln -s ${typecheckTsc.src}/tsc "$out/tsc"
  '';

  # A repository that enables uv under languages.python gets its uv workspace
  # synced and activated by this contract (enterShell item 5), never by
  # devenv's own python tasks.
  python = config.languages.python;
  uvProject = python.enable && python.uv.enable;

  # The Rust toolchain's own store bin, put ahead of this checkout's profile on
  # PATH (enterShell item 2). `cargo clippy` runs `cargo-clippy`, which sets
  # RUSTC_WORKSPACE_WRAPPER to the clippy-driver beside its own executable path
  # (current_exe, which on Darwin is the path that was executed, symlinks
  # unresolved), and cargo hashes that wrapper path into the identity of every
  # workspace unit it checks. Reached through
  # `<checkout>/tooling/direnv/.devenv/profile/bin`, the wrapper names the
  # checkout, so a copy-on-write clone at another path re-checks every
  # workspace crate under fresh unit directories although its target/ arrived
  # warm, and the stale ones pile up per checkout. Resolved here, cargo,
  # cargo-clippy and clippy-driver are one store path in every checkout.
  # rustc resolves here too, but cargo keys units on its `-vV` output and not
  # its path, so plain builds keep their units. The profile still carries the
  # same files for anything that names it.
  rustToolchainBin = "${config.languages.rust.toolchainPackage}/bin";

  # The cc-rs compiler variables this shell's `env` declares (a Linux shell
  # pins its native compiler there): compiler-variables.sh keeps them and
  # drops every other one the shell inherits (enterShell item 9).
  declaredCompilerVariables =
    lib.filter
    (name: builtins.match "((HOST|TARGET)_)?(CC|CXX|AR|RANLIB|CFLAGS|CXXFLAGS|ARFLAGS|RANLIBFLAGS)(_[a-z].*)?" name != null)
    (lib.attrNames config.env);

  # Expose pyflakes without propagating a second interpreter into the shell.
  pyflakesBin = pkgs.runCommandLocal "pyflakes-${pkgs.python3Packages.pyflakes.version}" {} ''
    mkdir -p "$out/bin"
    ln -s ${pkgs.python3Packages.pyflakes}/bin/pyflakes "$out/bin/pyflakes"
  '';

  # Expose the pinned lint Bun under a stable binary name in profile/bin so hooks
  # and scripts outside the devenv shell always reach smooBun even when a
  # repository replaces pkgs.bun with its own runtime build.
  smooLintBunBin = pkgs.runCommandLocal "smoo-lint-bun-${pkgs.smooBun.version}" {} ''
    mkdir -p "$out/bin"
    ln -s ${pkgs.smooBun}/bin/bun "$out/bin/smoo-lint-bun"
  '';

  # The Linux rust-std set every Linux Rust artifact ships for except
  # x86_64-unknown-linux-gnu. Every host's base shell carries it (see
  # `languages.rust.targets` below and the note above `profiles.linux-cross`).
  # zig and cargo-zigbuild are in the base shell (see `packages`).
  linuxToolchain = {
    languages.rust.targets = [
      "aarch64-unknown-linux-gnu"
      "x86_64-unknown-linux-musl"
      "aarch64-unknown-linux-musl"
    ];
  };

  # Pure-Nix Linux -> macOS (arm64 + x64) cross-compilation toolchain.
  # Fetches Apple's MacOSX26.4 SDK directly via nixpkgs's fetch-sdk.nix
  # (cached on cache.nixos.org; works on bread GARM/Forgejo runners AND
  # public GitHub ubuntu-latest contributor runners with zero MacBook uploads)
  # and wraps clang-unwrapped + ld64.lld with -Wl,-adhoc_codesign.
  darwinCross =
    if pkgs.stdenv.hostPlatform.isLinux
    then let
      appleSdkDir = "${pkgs.path}/pkgs/by-name/ap/apple-sdk";
      sdkVersions = builtins.fromJSON (builtins.readFile "${appleSdkDir}/metadata/versions.json");
      fetchSDK = pkgs.callPackage "${appleSdkDir}/common/fetch-sdk.nix" {};
      sdk = fetchSDK sdkVersions."26";
      clang = "${pkgs.llvmPackages.clang-unwrapped}/bin/clang";
      lld = "${pkgs.llvmPackages.lld}/bin/ld64.lld";
      mkDarwinCc = {
        name,
        targetPrefix,
        arch,
      }:
        pkgs.writeShellScriptBin name ''
          set -euo pipefail
          sdk="''${SDKROOT:-${sdk}}"
          deploy="''${MACOSX_DEPLOYMENT_TARGET:-11.0}"
          case "$deploy" in
            *.*.*) platform_min="$deploy" ;;
            *.*) platform_min="''${deploy}.0" ;;
            *) platform_min="''${deploy}.0.0" ;;
          esac
          is_compile_only=0
          for arg in "$@"; do
            if [ "$arg" = "-c" ] || [ "$arg" = "-E" ] || [ "$arg" = "-S" ]; then
              is_compile_only=1
              break
            fi
          done
          if [ "$is_compile_only" -eq 1 ]; then
            exec ${clang} \
              --target="${targetPrefix}''${deploy}" \
              -isysroot "$sdk" \
              -Qunused-arguments \
              "$@"
          else
            cowshed_lld=""
            if command -v cowshed-lld >/dev/null 2>&1; then
              cowshed_lld="$(command -v cowshed-lld)"
            elif [ -x "''${HOME:-}/.local/share/cowshed/bin/cowshed-lld" ]; then
              cowshed_lld="''${HOME}/.local/share/cowshed/bin/cowshed-lld"
            fi
            if [ -n "$cowshed_lld" ]; then
              exec "$cowshed_lld" --cc ${clang} --ld ${lld} -- \
                --target="${targetPrefix}''${deploy}" \
                -isysroot "$sdk" \
                -L"$sdk/usr/lib" \
                -F"$sdk/System/Library/Frameworks" \
                -Wl,-arch,${arch} \
                -Wl,-platform_version,macos,"$platform_min",${sdkVersions."26".version} \
                -Wl,-adhoc_codesign \
                -Qunused-arguments \
                "$@"
            fi
            exec ${clang} \
              --target="${targetPrefix}''${deploy}" \
              -isysroot "$sdk" \
              -fuse-ld=${lld} \
              -L"$sdk/usr/lib" \
              -F"$sdk/System/Library/Frameworks" \
              -Wl,-arch,${arch} \
              -Wl,-platform_version,macos,"$platform_min",${sdkVersions."26".version} \
              -Wl,-adhoc_codesign \
              -Qunused-arguments \
              "$@"
          fi
        '';
      aarch64Cc = mkDarwinCc {
        name = "aarch64-apple-darwin-cc";
        targetPrefix = "arm64-apple-macos";
        arch = "arm64";
      };
      x86_64Cc = mkDarwinCc {
        name = "x86_64-apple-darwin-cc";
        targetPrefix = "x86_64-apple-macos";
        arch = "x86_64";
      };
    in {
      inherit sdk aarch64Cc x86_64Cc;
      llvmAr = "${pkgs.llvmPackages.bintools-unwrapped}/bin/llvm-ar";
      packages = [
        aarch64Cc
        x86_64Cc
        pkgs.llvmPackages.lld
        pkgs.llvmPackages.bintools-unwrapped
        pkgs.llvmPackages.llvm
      ];
    }
    else null;

  # Shared runtime tools needed to execute prebuilt test binaries and JS/TS test
  # suites without pulling compilers (rustc, go, tsc, scriptc, mbx, zig) into
  # minimal macOS verification legs.
  baseTestRuntimePackages = [
    goPkgs.nodejs_26
    pkgs.bun
    smooLintBunBin
    pkgs.tidy
    pkgs.cargo-nextest
    pkgs.perl
    pkgs.git
    pkgs.coreutils
    pkgs.jq
    pkgs.ripgrep
  ];
in {
  # The one evaluation of the nixpkgs-go package set, as a module argument. A
  # repository's devenv.nix that needs this Go takes `goPkgs` instead of
  # importing the same Go inputs again and repeating package-set evaluation.
  _module.args.goPkgs = goPkgs;

  imports = [
    {
      # Apply after devenv assembles the pinned components: changing component
      # pins or PATH would create a second toolchain instead of patching it.
      #
      # On Darwin, oxalica/rust-overlay's mk-aggregated wraps $out/bin/cargo
      # with `--prefix DYLD_LIBRARY_PATH : ${curl.out}/lib` so cargo uses Nix
      # curl instead of Apple's /usr/lib/libcurl.4.dylib (which reads
      # /private/etc/ssl/openssl.cnf and fails inside sandboxes). Every child
      # cargo spawns — rustc, build scripts, cargo-nextest, git, mbx, python —
      # inherits DYLD_LIBRARY_PATH and probes the curl dir on every library
      # load. Replace the DYLD wrapper with a writable copy of the unwrapped
      # cargo whose libcurl load command points directly at Nix curl, then
      # ad-hoc re-sign for arm64.
      #
      # When a repository opts in via `smoo.rust.stripStdenvCc = true` (Darwin
      # Apple linker with languages.c disabled), also strip Nix's stdenv.cc
      # from target and build-script propagation.
      options.smoo.rust.stripStdenvCc =
        lib.mkEnableOption "stripping Nix stdenv.cc from the Darwin Rust toolchain (for Apple linker with languages.c disabled)";
      options.smoo.testRuntime = {
        packages = lib.mkOption {
          type = lib.types.listOf lib.types.package;
          default = [];
          description = ''
            Runtime tools and test emulators (e.g. S3 emulators, curl-impersonate)
            needed to execute prebuilt tests on lightweight test-runtime runners
            without building compilers. Automatically merged into `packages`.
          '';
        };
        env = lib.mkOption {
          type = lib.types.attrsOf lib.types.str;
          default = {};
          description = ''
            Environment variables exported alongside `smoo.testRuntime.packages`
            in both the default shell and `outputs.testRuntimeEnv`.
          '';
        };
      };
      options.languages.rust.toolchainPackage = lib.mkOption {
        apply = toolchain:
          if pkgs.stdenv.hostPlatform.isDarwin
          then
            toolchain.overrideAttrs (previous:
              {
                nativeBuildInputs =
                  (previous.nativeBuildInputs or [])
                  ++ [
                    (lib.getBin pkgs.darwin.cctools)
                    pkgs.darwin.sigtool
                  ];
                buildCommand =
                  (previous.buildCommand or "")
                  + ''
                    cargo="$out/bin/cargo"
                    if [ -f "$cargo" ] && [ ! -L "$cargo" ] && grep -qF "DYLD_LIBRARY_PATH" "$cargo"; then
                      cargoOriginal="$(sed -n 's/^exec "\([^"]*\)".*/\1/p' "$cargo")"
                      if [ -z "$cargoOriginal" ] || [ ! -x "$cargoOriginal" ]; then
                        echo "devenv.smoo.nix: could not locate unwrapped cargo binary from DYLD wrapper $cargo" >&2
                        exit 1
                      fi
                      rm "$cargo"
                      cp "$cargoOriginal" "$cargo"
                      chmod u+w "$cargo"
                      if ! install_name_tool -change \
                        /usr/lib/libcurl.4.dylib \
                        "${pkgs.curl.out}/lib/libcurl.4.dylib" \
                        "$cargo"
                      then
                        echo "devenv.smoo.nix: install_name_tool refused to rewrite /usr/lib/libcurl.4.dylib on $cargo (if Mach-O header padding is too short for the store path, switch to @rpath/libcurl.4.dylib with a symlink at \$out/lib/libcurl.4.dylib -> ${pkgs.curl.out}/lib/libcurl.4.dylib)" >&2
                        exit 1
                      fi
                      if ! otool -L "$cargo" | grep -qF "${pkgs.curl.out}/lib/libcurl.4.dylib"; then
                        echo "devenv.smoo.nix: install_name_tool succeeded on $cargo but otool -L does not reference ${pkgs.curl.out}/lib/libcurl.4.dylib" >&2
                        exit 1
                      fi
                      codesign -f -s - "$cargo"
                      chmod u-w "$cargo"
                    fi
                  '';
              }
              // lib.optionalAttrs (config.smoo.rust.stripStdenvCc) {
                propagatedBuildInputs = lib.remove pkgs.stdenv.cc (previous.propagatedBuildInputs or []);
                depsHostHostPropagated = lib.remove pkgs.stdenv.cc (previous.depsHostHostPropagated or []);
              })
          else toolchain;
      };
    }
  ];

  # nixpkgs carries actionlint, not the jdx fork. Supply the immutable upstream
  # release as a normal package, with the same pin in developer shells and CI.
  # Nix fetches/verifies it once; validation never installs or compiles a tool.
  overlays = [
    (_final: prev: let
      sources = {
        aarch64-darwin = {
          platform = "darwin_arm64";
          hash = "sha256-GtIQvSH0xwqB4L/+zG0iPayo3RPlf6aJl4cGT4tyTHw=";
        };
        x86_64-darwin = {
          platform = "darwin_amd64";
          hash = "sha256-A8y1LzvzxrG2NYaJpNMeXwXVWLMsC47a6sfEUqvn//Q=";
        };
        aarch64-linux = {
          platform = "linux_arm64";
          hash = "sha256-l4qfMsxO0dgblFY/xJZDuLOkjcuk0eoInZugX34X56c=";
        };
        x86_64-linux = {
          platform = "linux_amd64";
          hash = "sha256-AmvObQ7xlvWyK/Q6yxNI1HxdClrmHW7DvboSKagjFhs=";
        };
      };
      system = prev.stdenv.hostPlatform.system;
      source = sources.${system} or (throw "jactionlint: unsupported managed shell platform ${system}");
    in {
      jactionlint = prev.stdenvNoCC.mkDerivation rec {
        pname = "jactionlint";
        version = "2.0.2";
        src = prev.fetchurl {
          url = "https://github.com/jdx/jactionlint/releases/download/v${version}/jactionlint_${version}_${source.platform}.tar.gz";
          inherit (source) hash;
        };
        sourceRoot = ".";
        dontConfigure = true;
        dontBuild = true;
        # Preserve the upstream signed macOS executable; no strip/patch phase.
        dontFixup = true;
        installPhase = ''
          runHook preInstall
          install -Dm755 jactionlint "$out/bin/jactionlint"
          runHook postInstall
        '';
        meta = {
          description = "Static correctness, security and policy checker for GitHub Actions";
          homepage = "https://github.com/jdx/jactionlint";
          license = lib.licenses.mit;
          mainProgram = "jactionlint";
          platforms = builtins.attrNames sources;
        };
      };
    })
    # tidy: single-binary Prettier-compatible formatter replacing Biome format
    # and Prettier across JS/TS, JSON, HTML, CSS, YAML, Markdown, GraphQL, Vue,
    # and Handlebars. Pinned from immutable upstream release archives; profile/bin
    # precedes /usr/bin on PATH so this shadows macOS's HTML /usr/bin/tidy.
    (_final: prev: let
      sources = {
        aarch64-darwin = {
          target = "aarch64-apple-darwin";
          hash = "sha256-xuEUPp2II7hmZS97nxKEzDzoN+WINYd2kaGUENsxw0M=";
        };
        x86_64-darwin = {
          target = "x86_64-apple-darwin";
          hash = "sha256-H7YoQkSUSfeTWmo23l2iQ7FIwbu8QW2Fpa69gYuiovI=";
        };
        aarch64-linux = {
          target = "aarch64-unknown-linux-musl";
          hash = "sha256-Kc8l5DC+fIcHuKqVhpDMtH26dRO1Vxjo1nfe915O0Y8=";
        };
        x86_64-linux = {
          target = "x86_64-unknown-linux-musl";
          hash = "sha256-KOCS+QB0eq00qXx4hz2TlLFprkOH9hvqZmCXUrY9I8c=";
        };
      };
      system = prev.stdenv.hostPlatform.system;
      source = sources.${system} or (throw "tidy: unsupported managed shell platform ${system}");
    in {
      tidy = prev.stdenvNoCC.mkDerivation rec {
        pname = "tidy";
        version = "2.1.1";
        src = prev.fetchurl {
          url = "https://github.com/lukeed/tidy/releases/download/v${version}/tidy-${source.target}.tar.gz";
          inherit (source) hash;
        };
        sourceRoot = ".";
        dontConfigure = true;
        dontBuild = true;
        # Preserve the upstream signed macOS executable and static musl binary.
        dontFixup = true;
        installPhase = ''
          runHook preInstall
          install -Dm755 tidy "$out/bin/tidy"
          runHook postInstall
        '';
        meta = {
          description = "Fast multi-language code formatter";
          homepage = "https://github.com/lukeed/tidy";
          license = lib.licenses.mit;
          mainProgram = "tidy";
          platforms = builtins.attrNames sources;
        };
      };
    })
    # Bun, one build for every managed repository: a runtime is part of a cache
    # key and of what a test observes, so it is not pinned per repository.
    #
    # A daily canary, because no Bun release has what the fleet needs:
    # - `bun lint` exists in canary builds only (oven-sh/bun#46438).
    # - On macOS, 1.4.5 and earlier never reap a Bun.spawn child whose exit
    #   arrives during a nested event-loop tick: the child stays a zombie and
    #   `exited` never settles (oven-sh/bun#45365, #45527). Bun main has the fix
    #   at bd92f9bef; this canary is commit d82a8a7b9, 17 commits later.
    #
    # The archives are the npm registry's per-platform packages: a published
    # version is immutable there and the hashes below are the registry's own
    # integrity values. GitHub's `canary` release is a rolling tag, so it is
    # never fetched. Everything else is nixpkgs' derivation (autoPatchelf on
    # Linux, the ICU relink and re-sign on macOS): it takes `src` and its
    # platforms from `passthru.sources`, and an npm archive unpacks to
    # package/bin/bun where a release zip unpacks to ./bun.
    # The systems are nixpkgs' own three: the locked nixpkgs evaluates no
    # package set for x86_64-darwin.
    #
    # devenv applies a repository's input overlays before this module's, so
    # overlay order cannot decide whether a repository keeps its own `bun` (and
    # overriding `prev.bun` would rewrite a repository's own source build
    # instead of nixpkgs' package). `smooBun` therefore builds from nixpkgs' own
    # bun expression directly, so no overlay changes it, and `bun` is set to
    # `smooBun` only where `prev.bun` is still nixpkgs' own derivation: a
    # repository that builds its own runtime Bun keeps it, while SMOO_LINT_BUN
    # below always runs `smooBun` so lint and its built-in rules stay one pin
    # across every managed repository. Where no repository replaces `bun`, `bun`
    # and `smooBun` are one store path: one Bun, fetched once.
    #
    # Official Bun 1.5.0 release (ships `bun lint` and the macOS `Bun.spawn`
    # reap fix); `bun --version` prints `1.5.0`, matching
    # `packageManager = "bun@1.5.0"`.
    (_final: prev: let
      nixpkgsBun = prev.callPackage (prev.path + "/pkgs/by-name/bu/bun/package.nix") {};
      smooBun = nixpkgsBun.overrideAttrs (finalAttrs: previous: {
        version = "1.5.0";
        # nixpkgs warns when `version` changes and `src` is not set beside it.
        # Here `src` follows `passthru.sources`, as the derivation defines it.
        __intentionallyOverridingVersion = true;
        sourceRoot = "package/bin";
        passthru =
          previous.passthru
          // {
            sources = lib.mapAttrs (_system: source:
              prev.fetchurl {
                url = "https://registry.npmjs.org/@oven/bun-${source.platform}/-/bun-${source.platform}-${finalAttrs.version}.tgz";
                inherit (source) hash;
              }) {
              aarch64-darwin = {
                platform = "darwin-aarch64";
                hash = "sha512-4TxAYZCfVYcbjWLSCJQHnSHy6MO+XcVeyntguKYiUZfuYsQAVb3M0urLb4e6GkUosL6r3hfbZUwvjKTiG3uNNQ==";
              };
              aarch64-linux = {
                platform = "linux-aarch64";
                hash = "sha512-2wuCl4uzDRyEcce91YcO/znzgCJPHNQ4tWp8tA24hreFW0jVlOwochNZ4ikPQ7rLFuh13ZpnWj766m3JcrVYhQ==";
              };
              x86_64-linux = {
                # The baseline build, as nixpkgs' own x86_64-linux source: it
                # runs on a CPU without AVX2.
                platform = "linux-x64-baseline";
                hash = "sha512-IqKaO8sYyULHJnqfkC7fd8UxtUD92W08UjbQXDmode8b1vu3KOL0FKo3NitCi74Nua1+RESMdBBIyc1fPATCvA==";
              };
            };
          };
      });
    in {
      bun =
        if (prev.bun.drvPath or null) == nixpkgsBun.drvPath
        then smooBun
        else prev.bun;
      inherit smooBun;
    })
  ];

  env = lib.mkMerge [
    {
      # Nx otherwise defaults to three workers. Scale to the cores available in each
      # developer shell or CI runner; explicit --parallel flags still take precedence.
      NX_PARALLEL = "100%";
      # Every Nx daemon, when it starts, installs nx@latest from the registry
      # into a temporary directory to ask the newest release whether to prompt
      # for Nx Console and whether AI agent configuration is outdated, and
      # `nx configure-ai-agents` and `nx init` do the same. NX_USE_LOCAL answers
      # from the installed nx, so starting Nx installs nothing from the registry.
      # (A daemon still runs `git ls-remote` against GitHub's
      # nrwl/nx-ai-agents-config when an agent has both rules and Nx's MCP
      # configured; a cowshed sandbox runs Nx without a daemon.) It also makes
      # `nx migrate` run with the installed CLI instead of the newest one;
      # `NX_USE_LOCAL=false nx migrate` restores that for the one command.
      NX_USE_LOCAL = "true";
      # Nx loads every project-graph plugin in a worker process of its own by
      # default, so each daemon keeps one resident Node process per plugin
      # beside itself. Off, the daemon (or a daemonless client) loads them in
      # its own process. Measured on a 56-project consumer's shed (2026-10-22,
      # three restarts each): the same project graph and the same hash for all
      # 443 tasks of `nx run-many -t lint`; the daemon tree went from 8
      # processes, about 1.75 GB RSS, to 1 process, about 0.65 GB. Nx 24.0.3
      # reads only "false" as off (project-graph/plugins/isolation/enabled.js).
      NX_ISOLATE_PLUGINS = "false";
      SMOO_TYPECHECK_TSC = "${typecheckTsc}/bin/tsc";
      # The lint Bun the inferred `lint` runs and keys by store path: the
      # managed Bun of the overlay above, even where a repository's `bun` is
      # its own build.
      SMOO_LINT_BUN = "${pkgs.smooBun}/bin/bun";
      # The pinned tidy formatter the inferred `lint` runs and keys by store
      # path, so a tidy bump re-keys every lint target cleanly.
      SMOO_TIDY = "${pkgs.tidy}/bin/tidy";
    }
    # Playwright's downloaded Ubuntu browser has no runtime closure on NixOS
    # (CI reached the executable, then failed loading libglib-2.0.so.0). Use
    # the lock-pinned Nix browser and its libraries; smoo passes this executable
    # to the child before Playwright imports. Darwin keeps its native browser path.
    (lib.mkIf pkgs.stdenv.hostPlatform.isLinux {
      PLAYWRIGHT_CHROMIUM_EXECUTABLE_PATH = lib.getExe pkgs.chromium;
      SMOO_DARWIN_SDK = "${darwinCross.sdk}";
      SDKROOT = "${darwinCross.sdk}";
      CC_aarch64_apple_darwin = "${darwinCross.aarch64Cc}/bin/aarch64-apple-darwin-cc";
      AR_aarch64_apple_darwin = darwinCross.llvmAr;
      CARGO_TARGET_AARCH64_APPLE_DARWIN_LINKER = "${darwinCross.aarch64Cc}/bin/aarch64-apple-darwin-cc";
      CC_x86_64_apple_darwin = "${darwinCross.x86_64Cc}/bin/x86_64-apple-darwin-cc";
      AR_x86_64_apple_darwin = darwinCross.llvmAr;
      CARGO_TARGET_X86_64_APPLE_DARWIN_LINKER = "${darwinCross.x86_64Cc}/bin/x86_64-apple-darwin-cc";
    })
    config.smoo.testRuntime.env
  ];

  # Lightweight runtime-only closure for executing prebuilt tests (e.g. macOS
  # verification legs after Linux cross-compilation) while preserving every
  # runtime tool declared in `smoo.testRuntime` (S3 emulators, bun, nextest, etc.).
  outputs.testRuntimeProfile = pkgs.buildEnv {
    name = "smoo-test-runtime";
    paths = baseTestRuntimePackages ++ config.smoo.testRuntime.packages;
    ignoreCollisions = true;
  };
  outputs.testRuntimeEnv = pkgs.writeText "smoo-test-runtime-env.json" (builtins.toJSON (
    {
      SMOO_LINT_BUN = "${pkgs.smooBun}/bin/bun";
      SMOO_TIDY = "${pkgs.tidy}/bin/tidy";
    }
    // config.smoo.testRuntime.env
  ));

  # The compiler a consumer builds this repository with when it links a pinned
  # git source of it (developer-links.ts, `smoo monorepo link-git-sources`
  # runs `devenv build outputs.compilerEnv` in the fetched checkout): the native
  # TypeScript compiler and Go module source this shell exports through
  # ttsc-env.sh and SMOO_TYPECHECK_TSC, so a linked package is the bytes this
  # repository's own shell builds, never the consumer's compiler.
  outputs.compilerEnv = pkgs.writeText "smoo-compiler-env.json" (builtins.toJSON {
    TTSC_TSGO_BINARY = "${typecheckTsc}/bin/tsc";
    TTSC_TSGO_SOURCE = "${typecheckTscSource}/tsc";
    SMOO_TYPECHECK_TSC = "${typecheckTsc}/bin/tsc";
  });

  # devenv's Cachix integration adds one substituter, devenv.cachix.org, whose
  # signing key it fetches from the Cachix API whenever its per-user key file
  # (cachix_trusted_keys.json) lacks it. That cache holds nothing this shell
  # pulls: its packages come from devenv-nixpkgs, whose store paths
  # cache.nixos.org already serves, and the rest are built here. Off, devenv
  # makes no network call before evaluating, which matters wherever the API is
  # unreachable (a cowshed sandbox's gateway, an offline host). A host that
  # wants the cache anyway names it in its own nix.conf.
  cachix.enable = false;

  # No compiler cache is exported from this shell. One shell once exported
  # RUSTC_WRAPPER=sccache as a BARE NAME, which PATH then resolved per project —
  # which is how an unpatched binary from one profile came to serve clients from
  # another. Cargo's cache is mbx: a repository pins it in its own devenv, and
  # cowshed proves that pin against the mbx it installs beside itself
  # (specs/cowshed/05_gateway.md, "Pool selection and revision").

  # One toolchain for every repository and every workspace, pinned by devenv.lock
  # rather than by a rust-toolchain file. devenv resolves the channel through
  # rust-overlay, so a lock bump is the only thing that moves the compiler, and a
  # CI runner building this same shell gets the same rustc a laptop has.
  #
  # Nightly because the fleet needs `-Z` features (`-Zbuild-std`,
  # `panic=immediate-abort` for wasm artifacts) and there is no reason to keep a
  # second toolchain alongside for them. `version = "latest"` reads "newest
  # nightly the locked rust-overlay offers", not "whatever nightly exists today".
  #
  # `components` and fleet-wide `targets` belong to this module; repositories
  # add only platform- or product-specific targets in devenv.nix. These list
  # options merge, while `channel` and `version` are single-valued. A
  # `rust-toolchain.toml` is NOT the
  # mechanism here: nix cargo ignores it unless devenv is pointed at it with
  # `languages.rust.toolchainFile`, so such a file is decoration that silently
  # disagrees with the shell.
  languages.rust = {
    enable = true;
    channel = "nightly";
    version = "latest";
    components = [
      "rustc"
      "cargo"
      "clippy"
      "rustfmt"
      "rust-analyzer"
      "rust-src"
    ];
    # Every repository builds WASM, so the shared shell always carries that std.
    # Keeping it here prevents each repo from restating the same target.
    # CI validates on Linux, so a macOS shell carries Linux's std and can
    # type-check the arm CI compiles. rust-std alone reaches every crate whose
    # dependency graph is pure Rust; a dependency that compiles C for the target
    # — ring, openssl-sys, libgit2-sys, libz-sys — additionally needs a C
    # compiler for the target: zig, driven by cargo-zigbuild, both in every
    # shell (see `packages` below).
    #
    # The reverse direction is not available at any price: type-checking an Apple
    # target from Linux needs an Apple SDK for those same C-building
    # dependencies, which is a licensing boundary rather than a missing package.
    targets =
      [
        "wasm32-unknown-unknown"
        "x86_64-unknown-linux-gnu"
      ]
      ++ linuxToolchain.languages.rust.targets
      ++ lib.optionals pkgs.stdenv.hostPlatform.isLinux [
        "aarch64-apple-darwin"
        "x86_64-apple-darwin"
      ];
  };

  # The Linux Rust toolchain is cargo-zigbuild driving zig, plus the Linux
  # rust-std set. It builds every published Linux Rust artifact — static musl
  # CLIs, glibc 2.17 N-API addons — and the `cargo-lint-cross` clippy, with the
  # same command on every host. zig carries glibc symbol-version stubs for every
  # glibc and the musl sources inside its own store path, so nothing on the
  # build machine reaches the artifact: no loader path, no RUNPATH, no build
  # host's glibc floor. cargo-zigbuild supplies the `zig cc` shims and per-triple
  # compiler variables itself, so this module sets no environment.
  #
  # Every host's base shell carries zig, cargo-zigbuild and the whole Linux
  # rust-std set, so `cargo-lint-cross` and every Linux artifact build run in
  # any checkout's shell and in the land gate's one Nx graph beside every other
  # gate task. On macOS the three targets beyond x86_64-unknown-linux-gnu are
  # about 0.5 GiB, fetched once per Nix store. They were a `linux-cross`
  # profile, which no fork inherits: cowshed carries the base shell's activation
  # to every fork (cowshed 11_shell.md, "Inherited shells"), while devenv keys a
  # profile's evaluation and its shell on the checkout's path, so the first
  # profile entry in a fresh fork evaluated from scratch (225 s, silent, inside
  # a consumer's land-gate watchdog, 2026-11-11). Cargo keys no unit on rustc's path
  # (cargo-toolchain-paths.ts), so the larger set moves no cargo task's key.
  #
  # Neither shell sets CARGO_BUILD_TARGET: the triple belongs to the Nx target
  # that asks for it (`cargo-lint-cross` passes `--target` explicitly), not to
  # the ambient environment. An ambient triple would make the check silently
  # host-local wherever it was missing, reporting green having compiled macOS,
  # and a host lint can never be mistaken for a cross one.
  # `linux-cross` adds nothing: it stays declared because devenv refuses a
  # profile the module does not define, and a caller that still passes
  # `-P linux-cross` keeps entering the same shell.
  profiles.linux-cross.module = {};

  # linux-cross is the only profile here, and the shape of the publish job is
  # why. A lean publish shell was measured and rejected, so the next reader does
  # not have to measure it again.
  #
  # The ceiling first: dropping rustc, Go, binaryen, the cargo helpers, python
  # and the clang/lldb tools leaves 2.21 GiB of a 5.41 GiB default closure
  # (`nix path-info -S` over the devenv profile, aarch64-darwin), and modules
  # only ADD — so collecting that saving means moving the toolchain OUT of base
  # and making every developer shell and every other CI job pass `-P`. A
  # forgotten flag then yields a shell that is quietly missing a compiler, which
  # is the same false green the paragraph above exists to prevent.
  #
  # Repair is what makes it unfixable rather than merely awkward. `smoo release
  # repair-pending` builds the historical release commits npm is missing, and it
  # gets their toolchain by running a plain `devenv shell` AT that checkout
  # (packages/cli/src/lib/devenv.ts). No flag is passed and none can be: devenv
  # throws for a profile the checked-out commit does not define — `Profile 'x'
  # not found. Available profiles: ...` — which is every release commit older
  # than the split. Leave the flag off and a post-split commit hands repair a
  # base without rustc; add it and every pre-split commit fails to evaluate.
  # Either way the break surfaces months later, in the one command whose whole
  # job is to recover a release that already went wrong.
  #
  # The publish job's OWN environment is not just publishing either: `smoo
  # release publish --prebuilt` runs each project's Nx `release-check` gate over
  # the merged artifacts, which is where a native or wasm artifact is validated
  # before it is packed. A lean publish shell removes those tools silently, from
  # the one step that exists to refuse a bad artifact.
  #
  # And it would not even pay: the Actions store cache is keyed on os+arch and
  # the devenv files and is blind to the profile, so a restore ships the whole
  # store regardless, while the save keeps the closure that job realized. A lean
  # publish job that won that immutable key would hand the CI workflow a store
  # with no toolchain in it. On any run where repair has work the saving is zero
  # anyway, because repair realizes the historical default shell inside the
  # same job.

  # One Go for every repository, same reasoning as the Rust toolchain: a compiler
  # is part of a cache key, so two of them mean two caches.
  # The typecheck compiler's Go 1.27 above is a build input of that one
  # derivation only: no shell, plugin or repository build ever runs it.
  #
  # Pinned to the patch release ttsc vendors inside its native package: ttsc
  # builds plugins with that SDK unless TTSC_GO_BINARY names another, so matching
  # it is how there is ONE Go rather than ours plus a dependency's. `smoo
  # monorepo check` enforces the match and fails with both versions when they
  # diverge, which is what makes this pin a maintained invariant instead of a
  # comment that rots.
  #
  # When the repository's main nixpkgs does not carry that patch (e.g. while
  # pinned behind rolling), a repository may declare a lock-pinned `nixpkgs-go`
  # input for that one leaf package rather than forcing a fleet-wide bump; once
  # the main nixpkgs carries the matching patch (go1.27.4) and Node >= 26.8.0,
  # `nixpkgs-go` is omitted and `goPkgs` resolves directly to `pkgs`. Not every
  # pairing is reachable: ttsc 0.28.1/0.28.2 vendor go1.26.6, which NO channel
  # packages, so when no revision offers the vendored patch the ttsc pin moves.
  #
  # The ownership boundary this pin sits inside, unchanged by it: our code is
  # built with the Go devenv provides, a dependency may vendor its own SDK, and
  # neither may leak GOROOT into the other. Go therefore arrives via `packages`
  # and NOT `languages.go.enable`, which would export GOROOT; on PATH only, each
  # toolchain resolves its own GOROOT from its own binary. With the versions
  # matched that crossing cannot misfire at all, so the unset in enterShell is
  # belt-and-braces rather than the fix.
  # Node tracks the newest AWS Lambda managed runtime, currently nodejs26.x. It
  # lives here rather than in each repository's devenv.nix because it is a
  # fleet-wide fact: declared in three places, the next bump has to find all
  # three, and the one it misses re-splits the fleet.
  #
  # An explicit major, NOT `nodejs_latest`. A tool that participates in cache keys
  # and native-addon ABI must not be spelled "whatever is newest" in one
  # repository and a fixed major in the others — and the two spellings agreeing
  # today is precisely what makes the drift invisible, because the fleet looks
  # unified right up to the lock bump that splits it. A floating attribute is a
  # version that changes without a commit, so it cannot be reviewed or bisected.
  #
  # 26 also closes a split this axis caused once: 24.0.x declares URLPattern in a
  # way that TS2403-conflicts with lib.dom in consumers emitting declarations,
  # which forced a ~24.13.0 floor on one side; 26 is DOM-compatible.
  #
  # `@types/node`, `engines.node` and `packageManager` are derived from this pin
  # rather than maintained beside it — smoo's syncRootRuntimeVersions reads the
  # shell's Node major, so this line moves them.
  #
  # Resolved from `goPkgs` (`inputs.nixpkgs-go` when pinned, else `pkgs`).
  # Requires >= 26.8.0: below 26.8.0 Node's CommonJS resolver stops its realpath
  # walk at the first cached component after stat-ing a socket or fifo
  # (nodejs/node#51142, fixed in 26.8.0 by nodejs/node#65113), breaking Nx's
  # native binding load after a cargo-zigbuild sub-pool closes its socket/fifo.
  # `executors/cargo-zigbuild/executor.test.ts` holds the shell's Node to it.
  packages =
    [
      goPkgs.go_1_27
      # The pinned native TypeScript compiler and its Go module source enter the
      # devenv profile (profile/bin/tsc and profile/tsc) so ttsc-env.sh can name
      # both by checkout path inside the shell and from git hooks outside it.
      typecheckTsc
      typecheckTscSource
      goPkgs.nodejs_26
      pkgs.binaryen
      # The managed Bun of the overlay above: shell entry, the git hooks and
      # every repository's `bun` commands run it.
      pkgs.bun
      smooLintBunBin
      # The pinned tidy formatter: profile/bin precedes /usr/bin on PATH so it
      # shadows macOS's HTML /usr/bin/tidy in shells and git hooks alike.
      pkgs.tidy
      # Pinned Oxlint binary for .oxlintrc.json / oxlint.config.ts and Oxlint
      # JS plugins that bun lint (eslint.config.* reader) does not execute.
      pkgs.oxlint
      # Pinned ripgrep (+pcre2) used by smoo public-denylist commit hooks and tests.
      pkgs.ripgrep
      # Smoo's GitHub Actions validator uses the managed prebuilt package above.
      pkgs.jactionlint
      # Keep jactionlint's default shell and Python checks in the same pinned closure.
      pkgs.shellcheck-minimal
      pyflakesBin
      # Test runner for inferred Cargo test targets. Generated targets must never
      # depend on an ambient host installation that CI does not reproduce.
      pkgs.cargo-nextest
      # The nx-plugin's Cargo retention holds Cargo's profile locks through a
      # perl child: perl's flock is the flock(2) Cargo takes, and the kernel
      # drops it with the child however the Nx process ends.
      pkgs.perl
      # The stable-toolchain arm of smoo's workspace feature-unification policy:
      # `cargo hakari` generates and wires the workspace-hack crate that unifies
      # features when `[resolver] feature-unification` — nightly-only, and what
      # the channel above selects — is unavailable. `smoo monorepo validate` runs
      # `cargo hakari verify` for a workspace that took that route.
      pkgs.cargo-hakari
      # The C compiler driver of every scriptc-<arch>-<family> target, on every
      # host: scriptc refuses an SCRIPTC_TARGET build unless SCRIPTC_CC=zigcc
      # (no other driver has cross sysroots), and the host's own platform builds
      # the same way, so the darwin-x64 binary a macOS publish leg builds on an
      # arm64 runner and the darwin-arm64 one a developer builds take one path.
      # A profile cannot carry it: repair-pending rebuilds historical release
      # commits in a plain `devenv shell`, which passes no profile (see the note
      # on profiles below). The closure is about 380 MiB, fetched once per Nix
      # store, not per checkout.
      pkgs.zig
      # Drives zig as the C compiler and linker of every Linux triple, for the
      # Linux artifacts and for the `cargo-lint-cross` clippy, which therefore
      # runs in every shell and in the land gate's Nx graph.
      pkgs.cargo-zigbuild
    ]
    ++ config.smoo.testRuntime.packages
    ++ lib.optionals pkgs.stdenv.hostPlatform.isLinux ([pkgs.chromium] ++ darwinCross.packages);

  # devenv wraps the Python interpreter to find native libraries in
  # `languages.python.libraries`, whose default is this checkout's
  # `.devenv/profile`. That path then lands in the interpreter's store path, the
  # profile that holds it, PKG_CONFIG_PATH and the uv environment built with it,
  # so every clone evaluates and builds its own interpreter and profile on first
  # entry, every cache keyed on the build environment misses — ttsc hashes
  # PKG_CONFIG_PATH into its plugin key and rebuilds the Go plugin per clone —
  # and a copied uv environment names another checkout's interpreter. Cleared,
  # the interpreter is one store path in every checkout. devenv still adds the
  # C++ runtime; a wheel that needs another library names that library here.
  languages.python.libraries = lib.mkDefault [];

  # The stdenv build variables the shell derivation leaks beyond the ones devenv
  # already drops: generic names (`name`, `system`) that collide with any
  # script's own, and builder-only settings (NIX_CFLAGS_COMPILE,
  # SOURCE_DATE_EPOCH, the sandbox profiles) that change what a compiler run
  # from the shell produces. The shell is a place to run tools, not a builder.
  # mkOptionDefault: devenv's own default list stays, this one joins it.
  unsetEnvVars = lib.mkOptionDefault [
    "CONFIG_SHELL"
    "DETERMINISTIC_BUILD"
    "IN_NIX_SHELL"
    "MACOSX_DEPLOYMENT_TARGET"
    "NIX_CFLAGS_COMPILE"
    "NIX_COREFOUNDATION_RPATH"
    "NIX_DONT_SET_RPATH"
    "NIX_DONT_SET_RPATH_FOR_BUILD"
    "NIX_ENFORCE_NO_NATIVE"
    "NIX_IGNORE_LD_THROUGH_GCC"
    "NIX_INDENT_MAKE"
    "NIX_NO_SELF_RPATH"
    "NIX_STORE"
    "PATH_LOCALE"
    "SOURCE_DATE_EPOCH"
    "__darwinAllowLocalNetworking"
    "__impureHostDeps"
    "__propagatedImpureHostDeps"
    "__propagatedSandboxProfile"
    "__sandboxProfile"
    "cmakeFlags"
    "configureFlags"
    "mesonFlags"
    "name"
    "system"
  ];

  # Shell entry's installs are devenv tasks ordered before devenv:enterShell, so
  # devenv decides when they run and an unchanged checkout starts no installer.
  #
  # smoo:install runs `bun install` (and `uv sync` for a uv project) through
  # setup-environment.ts when anything they read changed: execIfModified keys
  # each file by content hash, by its path relative to tooling/direnv (so a
  # copy-on-write clone at another path is unchanged), honouring .gitignore.
  # The globs over-match (a fixture's package.json), which costs a no-op
  # install. node_modules/.smoo-install is the stamp a successful install
  # writes; named literally it is checked although node_modules is ignored, so
  # deleting node_modules reinstalls. The script keeps its own per-installer
  # digest under the install lock, so two shells entering at once install once.
  # The scripts themselves are inputs: a new setup-environment.ts reruns.
  #
  # A uv project also has live installed state: a copied environment can hold
  # an absolute editable mapping while every input digest is unchanged. Its
  # status joins the installer's own input stamps and relocation witness;
  # non-Python projects retain the input-only task cache below.
  #
  # smoo:cargo-fetch establishes what the Nx plugin's offline `cargo metadata
  # --locked` needs: every Cargo workspace's locked packages in CARGO_HOME. Its
  # stamps live in smoo's user cache and count only while CARGO_HOME names the
  # directory they were fetched into, which differs per host and per sandbox
  # and no checkout path can name, so it is gated by `status` (exit 0 when
  # CARGO_HOME holds them) rather than execIfModified.
  #
  # Each fetch is bounded (tooling/direnv/cargo-fetch-bound.ts): cargo holds its
  # global package-cache lock while it runs, so a fetch that stalls stops every
  # cargo that shares CARGO_HOME. It runs in a process group of its own under a
  # deadline that kills the group, and git, which has no low-speed limit of its
  # own, drops a transfer that has all but stopped. A fetch that ends either
  # way fails the task and records nothing.
  #
  # smoo:developer-links points the packages the root package.json's
  # `smoo.developerLinks` declares at their local checkouts, after an install
  # and in every tree that installed them (tooling/direnv/developer-links.ts).
  # Gated by `status` too: a clone or an install can lose a link without any
  # file devenv watches changing. Stale install links, including external Nx
  # aliases, run the managed Bun installer before declarations are applied.
  # A runner links nothing.
  #
  # A failed task does not fail shell entry (devenv reports it and the shell
  # still loads, so the tools to repair it stay available), with one
  # exception: smoo:developer-links refusing the declared links. A shell on
  # links its declaration does not describe runs another build than it says
  # (a live checkout whose build is stale, with no sealed snapshot to serve
  # instead), and the repair is in the provider checkout, not in this shell.
  # So the prologue below asks `setup-environment.ts --links --refusal` once
  # the tasks have run, and fails entry with the planner's reason: the answer
  # is read from the providers at that entry, so the entry after the provider
  # is rebuilt goes in with no step between, and nothing of a refusal outlives
  # it. devenv also evaluates the whole enterShell script once before it runs
  # any task, only to capture the environment (it sets DEVENV_SKIP_TASKS), and
  # a script that fails in that pass stops the tasks that would repair: it
  # asks nothing there, and a manifest that declares no links starts no
  # process. CI runs both with `devenv tasks run`, which does fail;
  # setup-environment.ts is strict there.
  tasks = let
    setup = ''bun "$DEVENV_ROOT/setup-environment.ts"'';
    install = setup + lib.optionalString uvProject " --python ${python.package.interpreter}";
  in {
    "smoo:install" = {
      description = "bun install / uv sync when what they read changed";
      exec = install;
      status = lib.mkIf uvProject (install + " --check");
      execIfModified = lib.optionals (!uvProject) [
        "../../package.json"
        "../../bun.lock"
        "../../bun.lockb"
        "../../bunfig.toml"
        "../../**/package.json"
        "../../**/*.patch"
        "../../pyproject.toml"
        "../../uv.lock"
        "../../**/pyproject.toml"
        "../../tooling/workspace.gitconfig"
        "setup-environment.ts"
        "developer-links.ts"
        "installed-bun-links.ts"
        "linked-snapshots.ts"
        "secret-references.ts"
        "uv-relocation.ts"
        "../../node_modules/.smoo-install"
        "../../node_modules/@typescript/native/bin/tsc"
      ];
      before = ["devenv:enterShell"];
      showOutput = true;
    };
    "smoo:cargo-fetch" = {
      description = "cargo fetch --locked into CARGO_HOME for each Cargo workspace";
      exec = "${setup} --cargo";
      status = "${setup} --cargo --check";
      before = ["devenv:enterShell"];
      showOutput = true;
    };
    "smoo:developer-links" = {
      description = "repair stale install links and link declared local checkouts";
      exec = "${setup} --links";
      status = "${setup} --links --check";
      after = ["smoo:install"];
      before = ["devenv:enterShell"];
      showOutput = true;
    };
  };

  enterShell = lib.mkMerge [
    # Prologue, in order:
    #
    # 1. The devenv wrapper runs from tooling/direnv; every later step expects the
    #    workspace root. Once the tasks have run, the planner's refusal of the
    #    declared links (smoo:developer-links above) fails entry before any
    #    later step.
    # 2. PATH order is most-specific → least-specific, the same list the git hooks
    #    use, so a hook and a shell resolve one binary the same way. The Rust
    #    toolchain's store bin then goes ahead of all of it (rustToolchainBin
    #    above): the same files the profile links, named by a path no checkout
    #    owns.
    # 3. ttsc drives the native TypeScript 7 binary while Nx imports the TypeScript
    #    6 API, so the two must be named separately.
    # 4. ttsc caches its plugin binaries in the checkout's .cache/ttsc-plugins (the
    #    path the CI ttsc-plugin cache restores, and the output a repository's
    #    plugin build target declares). Its Go build cache is the host's,
    #    $HOME/.cache/ttsc/go-build: one cache serves every checkout's shared Go
    #    dependencies; each plugin host's own packages still compile per
    #    checkout. It is a directory of ttsc's own, so "ttsc clean" can reclaim
    #    it: ttsc never deletes a GOCACHE it did not resolve itself, and sharing
    #    GOCACHE once left 35G nothing could empty. GOFLAGS carries -trimpath,
    #    Go's stable way to keep absolute build paths out of an artifact. A
    #    value the caller exported wins for each. Where Go and the machine-wide
    #    caches live otherwise is the host's or the sandbox's business, not this
    #    shell's.
    # 5. Dependencies are installed by the smoo:install and smoo:cargo-fetch
    #    tasks above, which devenv runs before this prologue; the prologue only
    #    activates what they installed.
    #
    #    The uv project environment is devenv's UV_PROJECT_ENVIRONMENT, synced
    #    with the interpreter devenv would use and activated here after the
    #    sync. It lives under this checkout and names no path of it: uv creates
    #    it relocatable, setup-environment.ts rewrites the editable installs of
    #    workspace members relative to it, and the interpreter is the same
    #    store path everywhere (languages.python.libraries above). A
    #    copy-on-write clone copies it along with everything else, installed.
    #    devenv's own virtualenv and uv sync tasks are refused below: they
    #    activate the environment from its own activation script — which in a
    #    clone names the original checkout — before this prologue runs, and key
    #    their skip on pyproject.toml alone.
    #
    #    A local install failure is reported and the shell still loads, so the
    #    tools to repair it stay available; CI fails. Repo-owned enterShell
    #    bodies merge after this prologue.
    # 6. Shell entry resolves the `shell` group of `smoo.secrets`, only when it
    #    installs, and nothing else. Shell entry happens on every direnv reload
    #    and every `devenv shell -- <command>`, and a provider command that runs
    #    then is a credential prompt on every one of them (1Password authorises
    #    per requesting process lineage, and this one is new each time). A
    #    credential only one deliberate command needs belongs to that command:
    #    `smoo secrets run <group> <command...>`. The full statement, and the
    #    derivation below, live in tooling/direnv/secret-references.ts.
    #
    #    A group is derived from what the repository already declares, so
    #    nothing restates it:
    #
    #    The variable `smoo.remoteCache.tokenSecret` names is group
    #    `nx-cache`, and shell entry never resolves it. Nx reads
    #    NX_SELF_HOSTED_REMOTE_CACHE_SERVER and _ACCESS_TOKEN from the
    #    environment when it runs: CI injects them into the job, a developer
    #    exports the token once in the terminal that wants the cache (for
    #    example `op signin`, then the declared command), and every nested
    #    shell inherits it. Absent, Nx runs with the local cache only.
    #
    #    A variable `.npmrc` interpolates as `${VAR}` is group `registry`,
    #    deferred rather than resolved, so setup-environment.ts installs
    #    without it. An installed checkout contacts no registry, which is why
    #    that costs nothing in the common case; an install that genuinely
    #    needs one fails naming the variable, and `smoo secrets run registry
    #    bun install` supplies it for that one command.
    # 7. GOROOT is unset rather than set. With devenv's Go pinned to the patch
    #    release ttsc vendors, a GOROOT crossing cannot misfire on version at all,
    #    so this is belt-and-braces rather than the fix — it keeps the isolation
    #    boundary intact even while the two are momentarily out of step, e.g. after
    #    a ttsc bump and before the Go pin follows it. The boundary itself: our Go
    #    comes from devenv, a dependency may vendor its own SDK, and neither may
    #    leak GOROOT into the other. An inherited GOROOT names exactly one
    #    toolchain and so is wrong for at least one side, surfacing as `compile:
    #    version does not match go tool version`. Absent the variable, every Go
    #    resolves its own GOROOT from its own binary, which makes "whose Go is
    #    whose" a property of which binary is invoked — the only thing that can
    #    actually be reasoned about.
    # 8. On Darwin, Xcode answers for the Apple toolchain: nix CC/CXX, a
    #    nix-store SDKROOT and DEVELOPER_DIR, and every store PATH entry carrying
    #    nixpkgs xcbuild's `xcrun` are dropped, each one announced, so Xcode's
    #    clang compiles against the licensed SDK and `xcrun` is Apple's.
    #    tooling/direnv/apple-developer.sh does it and states why.
    # 9. cc-rs's compiler variables are this shell's: the ones its `env`
    #    declares and no others. tooling/direnv/compiler-variables.sh drops
    #    and announces every other one the shell inherits, and states why.
    # Nx's own socket fallback (under HOME or TMPDIR) can exceed the Unix socket
    # limit in a checkout, and an inherited NX_SOCKET_DIR may be another
    # workspace's: tooling/direnv/nx-socket-dir.sh, sourced below, names this
    # workspace's own, and binds NX_WORKSPACE_ROOT_PATH, which the smoo Nx
    # wrappers read to decide whether inherited Nx overrides belong to the root
    # they run.
    (lib.mkBefore ''
      cd "$DEVENV_ROOT/../.."
      # smoo:developer-links (tasks above) refusing the declared links fails
      # shell entry with the planner's reason, asked of the providers now. Only
      # the entry proper asks, and only a manifest that declares links.
      if [ -z "''${DEVENV_SKIP_TASKS:-}" ] && grep -qF developerLinks package.json; then
        bun "$DEVENV_ROOT/setup-environment.ts" --links --refusal || exit $?
      fi
      # A bare assignment: export's status would hide repo-path's refusal of a
      # cowshed workspace it could not serve, and the shell would enter with an
      # empty PATH.
      PATH="$("$PWD/tooling/direnv/repo-path")" || exit $?
      # Direct `devenv shell` skips .envrc. Reuse cowshed's one environment writer
      # before project hooks, rather than restating its CI/compiler-cache policy.
      # After repo-path, which serves a workspace cowshed had not served yet, so
      # the shell enters on the file that serve wrote.
      if [ -f .cowshed/env ]; then
        . "$PWD/.cowshed/env"
      fi
      export PATH="${rustToolchainBin}:$PATH"
      # devenv enters the shell with TMPDIR unset (not empty) on every platform.
      # Tools then fall back to /tmp, which on Darwin is not the per-user
      # temporary directory the OS hands out, and a test that asserts the
      # parent carries TMPDIR (so its env_clear check means something) fails in
      # the shell and passes outside it. Ask the OS; an explicit value wins.
      if [ -z "''${TMPDIR:-}" ]; then
        TMPDIR="$(getconf DARWIN_USER_TEMP_DIR 2>/dev/null || true)"
        export TMPDIR="''${TMPDIR:-/tmp}"
      fi
      # ttsc's compiler and caches: tooling/direnv/ttsc-env.sh, shared with the
      # git hooks, which run outside this shell. It reads the inherited
      # NX_WORKSPACE_ROOT_PATH, so it runs before nx-socket-dir.sh rebinds it.
      . "$DEVENV_ROOT/ttsc-env.sh"
      export GOFLAGS="''${GOFLAGS:--trimpath}"
      unset GOROOT
      ${lib.optionalString uvProject ''
        if [ -f pyproject.toml ]; then
          # The installer above owns sync and rewrites editable mappings after it.
          # A reader's uv run must not rewrite them to this checkout's absolute path.
          export UV_NO_SYNC=1
          export VIRTUAL_ENV="$UV_PROJECT_ENVIRONMENT"
          export PATH="$VIRTUAL_ENV/bin:$PATH"
        fi
      ''}
      # Nx's workspace root and socket dir: tooling/direnv/nx-socket-dir.sh
      # gives every workspace its own socket dir, and in a cowshed checkout the
      # one literal path its host shells and sandboxed jobs all share, and
      # states why.
      . "$DEVENV_ROOT/nx-socket-dir.sh" || exit $?
      . "$DEVENV_ROOT/compiler-variables.sh" ${lib.escapeShellArgs declaredCompilerVariables}
      ${lib.optionalString pkgs.stdenv.isDarwin ''
        . "$DEVENV_ROOT/apple-developer.sh" /nix/store
      ''}
    '')
    # Epilogue, after every project step (a project's own enterShell may resolve
    # SDKROOT/compilers; the toolchain identity must see the final values). The
    # stamp logic lives in toolchain-stamp.ts; see its header for why.
    (lib.mkAfter ''
          # Project hooks may prepend real Cargo. Reuse the managed PATH writer
      # last: its served install identity is the host's, not the private HOME.
      PATH="$("$DEVENV_ROOT/repo-path")" || exit $?
      bun "$DEVENV_ROOT/toolchain-stamp.ts" || exit $?
      if [ -n "$DEVENV_SHELL_PWD" ]; then
        cd "$DEVENV_SHELL_PWD"
      fi
    '')
  ];

  assertions = [
    {
      assertion = !(uvProject && (python.venv.enable || python.uv.sync.enable));
      message = ''
        devenv.smoo.nix syncs and activates the uv project environment itself (enterShell item 5).
        Set languages.python.venv.enable and languages.python.uv.sync.enable to false in devenv.nix:
        devenv's tasks activate the environment from its own activation script, which in a
        copy-on-write clone names the original checkout, and skip the sync while uv.lock changes.
      '';
    }
  ];
}
