{
  description = "PySpark and Big Data Development Environment";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
  };

  outputs = { self, nixpkgs, ... }:
    let
      system = "x86_64-linux";
      pkgs = import nixpkgs {
        inherit system;
      };
      lib = pkgs.lib;

      # changeme
      currentAssignmentNum = "finalProj";
      homedir = "/s/bach/m/under/C837275181/435BASE/MYPROJECTS";
      sourceDir = "src";
      runCommand = "${homedir}/${currentAssignmentNum}/__main__.py";

      quickSubmitProgram = pkgs.writeShellScriptBin "internalSparkSubmit" ''
        #!/usr/bin/env bash
        projects="${homedir}"
        acc="C837275181"
        server="lima.cs.colostate.edu"
        port="30236"
        ssh "''${acc}@''${server}" mkdir -p "${homedir}/${currentAssignmentNum}"
        scp -r "${sourceDir}"/* "''${acc}@''${server}:${homedir}/${currentAssignmentNum}" > /dev/null
        ssh "''${acc}@''${server}" hadoop fs -rm -r -f /${currentAssignmentNum}/out
        ssh "''${acc}@''${server}" hadoop fs -mkdir /${currentAssignmentNum}/out
        ssh "''${acc}@''${server}" hadoop fs -mkdir -p /${currentAssignmentNum}/checkpoint
        ssh "''${acc}@''${server}" spark-submit --master "spark://''${server}:''${port}" "${runCommand}"
      '';
      quickSubmitExecutable = pkgs.writeShellScriptBin "quickSparkSubmit" ''
        if command -v firejail >/dev/null 2>&1; then
          firejail --noprofile --netns=csu-vpn ${lib.getExe quickSubmitProgram}
        else
          ${lib.getExe quickSubmitProgram}
        fi
      '';
    in
    {
      devShells.${system}.default = pkgs.mkShell {
        buildInputs = with pkgs; [
          openjdk17          # Updated from openjdk11 to openjdk17
          python314
          python314Packages.numpy
          python314Packages.pandas
          python314Packages.pyspark
          quickSubmitExecutable
        ];

        shellHook = ''
          echo "PySpark & Big Data Nix Environment Ready!"
          export JAVA_HOME="${pkgs.openjdk17}"
        '';
      };
    };
}
