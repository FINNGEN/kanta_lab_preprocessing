if __name__ == "__main__":
    from argparse import ArgumentParser

    from kanta import intake
    from kanta.intake import assemble

    parser = ArgumentParser(description="Kanta Lab intake: raw main + free-text file pairs ⇒ the engine's input.")
    intake.add_args(parser)
    parser.add_argument(
        "--prefix",
        default=None,
        help="Output names: <prefix>_assembled.parquet and <prefix>.parquet (as the WDL names them; default: the "
        "source files' shared name start, e.g. finngen_R15_kanta_laboratory_responses)",
    )
    parser.add_argument("--keep-intermediate-files", action="store_true",
                        help="Keep intermediate files, useful for debugging.")
    args = parser.parse_args()
    args.source_list_file = assemble.readable_source_list(args.source_list_file)  # a pipe can be read only once
    prefix = args.prefix or assemble.shared_root(args.source_list_file)
    # the same names as the separate steps (and the WDL) give them
    intake.run(args, args.output_dir / f"{prefix}_assembled.parquet", args.output_dir / f"{prefix}.parquet",
               args.keep_intermediate_files)
