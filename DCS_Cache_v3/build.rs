#[path = "codegen/mod.rs"]
mod codegen;

fn main() {
    println!("cargo:rerun-if-changed=web/dist");
    println!("cargo:rerun-if-changed=contracts/datasets.json");
    println!("cargo:rerun-if-changed=codegen/mod.rs");
    println!("cargo:rerun-if-changed=codegen/csharp.rs");
    println!("cargo:rerun-if-changed=codegen/sql_admin.rs");
    println!("cargo:rerun-if-changed=codegen/records.rs");
    println!("cargo:rerun-if-changed=codegen/schema.rs");
    println!("cargo:rerun-if-changed=codegen/legacy-v3.json");
    let source = std::fs::read_to_string("contracts/datasets.json").expect("read contract");
    let generated = codegen::generate(&source).expect("valid dataset contract");
    let output = std::path::PathBuf::from(std::env::var_os("OUT_DIR").unwrap());
    std::fs::write(output.join("contracts.rs"), generated).expect("write generated contracts");
    std::fs::write(
        output.join("sql_contracts.rs"),
        codegen::generate_sql(&source).expect("valid SQL row bindings"),
    )
    .expect("write generated SQL row bindings");
}
