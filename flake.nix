{
  description = "Rust development environment for Ripple Views";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";

    qlty = {
      url = "github:nivox/qlty-flake";
      inputs.nixpkgs.follows = "nixpkgs";
    };
  };

  outputs = { nixpkgs, qlty, ... }:
    let
      systems = [
        "x86_64-linux"
        "aarch64-linux"
        "x86_64-darwin"
        "aarch64-darwin"
      ];
      forAllSystems = nixpkgs.lib.genAttrs systems;
    in
    {
      devShells = forAllSystems (system:
        let
          pkgs = import nixpkgs { inherit system; };
        in
        {
          default = pkgs.mkShell {
            packages = with pkgs; [
              cargo
              rustc
              rustfmt
              clippy
              rust-analyzer
              pkg-config
              protobuf
              cmake
              mongoc
              openssl
              cyrus_sasl
              zlib
              luajit
              (python3.withPackages (ps: [ ps.pymongo ps.websockets ]))
              jq
              time
              stdenv.cc
              qlty.packages.${system}.qlty
            ] ++ lib.optionals stdenv.hostPlatform.isLinux [ util-linux ];

            RUST_SRC_PATH = "${pkgs.rustPlatform.rustLibSrc}";
          };
        });
    };
}
