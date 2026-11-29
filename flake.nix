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

      # changeme
      currentAssignmentNum = "hw2";
      currentAssignment = "${currentAssignmentNum}/submission.py";

      quickSubmitProgram = pkgs.writeShellScriptBin "quickSparkSubmit" ''
        #!/usr/bin/env bash
        projects="/s/bach/m/under/C837275181/435BASE/MYPROJECTS"
        acc="C837275181"
        server="lima.cs.colostate.edu"
        port="30236"
        scp -r "${currentAssignmentNum}" "''\${acc}@''\${server}:''\${projects}"
        ssh "''\${acc}@''\${server}" hadoop fs -rm -r -f /${currentAssignmentNum}/out
        ssh "''\${acc}@''\${server}" hadoop fs -mkdir /${currentAssignmentNum}/out
        ssh "''\${acc}@''\${server}" hadoop fs -mkdir -p /${currentAssignmentNum}/checkpoint
        ssh "''\${acc}@''\${server}" spark-submit --master "spark://''\${server}:''\${port}" "''\${projects}/${currentAssignment}"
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
          quickSubmitProgram
        ];

        shellHook = ''
          echo "PySpark & Big Data Nix Environment Ready!"
          export JAVA_HOME="${pkgs.openjdk17}"
        '';
      };
    };
}
