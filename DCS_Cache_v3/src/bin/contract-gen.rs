#[path = "../../codegen/mod.rs"]
mod codegen;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let mut args: Vec<_> = std::env::args().skip(1).collect();
    let csharp = args.first().is_some_and(|s| s == "--csharp");
    let sql = args.first().is_some_and(|s| s == "--sql-registration");
    let metadata = args.first().is_some_and(|s| s == "--metadata");
    if csharp || sql || metadata {
        args.remove(0);
    }
    if args.len() != 2 {
        return Err(
            "usage: contract-gen [--csharp|--sql-registration|--metadata] <contract.json> <output>"
                .into(),
        );
    }
    let source = std::fs::read_to_string(&args[0])?;
    let generated = if csharp {
        codegen::generate_csharp(&source)?
    } else if metadata {
        codegen::generate_metadata(&source)?
    } else if sql {
        codegen::generate_sql_registration(&source)?
    } else {
        codegen::generate(&source)?
    };
    std::fs::write(&args[1], generated)?;
    println!("Generated {}", args[1]);
    Ok(())
}
