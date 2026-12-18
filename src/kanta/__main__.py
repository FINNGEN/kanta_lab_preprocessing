"""The whole pipeline, locally: intake, then engine (each also runs on its own, as the WDL runs them)."""
if __name__ == "__main__":
    import datetime
    from argparse import ArgumentParser

    from kanta import config, engine, intake
    from kanta.intake import assemble

    parser = ArgumentParser(description="Kanta Lab preprocessing pipeline: raw data ⇒ clean data")
    intake.add_args(parser)
    parser.add_argument("--prefix", default=config.DEFAULT_FILE_PREFIX,
                        help=f"Start of the output file names, e.g. finngen_R15 (default: {config.DEFAULT_FILE_PREFIX})")
    engine.add_args(parser)
    args = parser.parse_args()
    args.source_list_file = assemble.readable_source_list(args.source_list_file)  # a pipe can be read only once

    today = datetime.datetime.now(tz=datetime.UTC).date()
    name = f"{args.prefix}_kanta_laboratory_responses"
    engine_prefix = args.output_dir / f"{name}_1.0_{today}"
    engine_files = engine.output_files(engine_prefix)  # checked before the intake runs
    tidied = args.output_dir / f"{name}_internal_1.0_{today}.parquet"
    intake.run(args, args.output_dir / f"{name}.assemble-stage.{today}.parquet", tidied, args.keep_intermediate_files)
    engine.run(args, tidied, engine_prefix, engine_files)
