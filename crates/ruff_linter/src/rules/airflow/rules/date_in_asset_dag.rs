use ruff_macros::{ViolationMetadata, derive_message_formats};
use ruff_python_ast::{ArgOrKeyword, Expr, ExprCall, ExprStringLiteral, Stmt};
use ruff_python_semantic::analyze::typing;
use ruff_python_semantic::{Modules, ScopeKind, SemanticModel};
use ruff_python_stdlib::identifiers::is_identifier;
use ruff_text_size::Ranged;

use crate::Violation;
use crate::checkers::ast::Checker;
use crate::codes::Category;

/// ## What it does
/// Checks for date variables in Airflow task templates in Dags scheduled
/// exclusively by assets.
///
/// ## Why is this bad?
/// In Airflow 3, asset-triggered runs have no logical date. Airflow omits
/// `logical_date`, `ds`, `ds_nodash`, `ts`, `ts_nodash`, `ts_nodash_with_tz`,
/// `data_interval_start`, and `data_interval_end` from the template context.
/// With the default Jinja settings, rendering an undefined variable fails
/// before the task runs.
///
/// If the task can run without a date, provide a fallback. To identify
/// a Dag run, use `run_id`.
///
/// ## Example
/// ```python
/// from airflow.providers.standard.operators.bash import BashOperator
/// from airflow.sdk import DAG, Asset
///
/// with DAG("process_orders", schedule=[Asset("orders")]):
///     BashOperator(task_id="log_date", bash_command="echo {{ ds }}")
/// ```
///
/// Use instead:
/// ```python
/// from airflow.providers.standard.operators.bash import BashOperator
/// from airflow.sdk import DAG, Asset
///
/// with DAG("process_orders", schedule=[Asset("orders")]):
///     BashOperator(task_id="log_date", bash_command="echo {{ ds | default('unknown') }}")
/// ```
///
/// ## Known problems
/// The rule recognizes a nonempty list of `Asset` instances in `schedule`
/// and skips Dags with custom Jinja settings. It checks simple variable
/// substitutions in the following string literals.
///
/// - The `bash_command` of a standard `BashOperator` directly inside a
///   module-level `with DAG(...)` block.
/// - Arguments passed directly to a local `@task` function inside a
///   `@dag` function.
///
/// ## References
/// - [Airflow templates reference](https://airflow.apache.org/docs/apache-airflow/stable/templates-ref.html)
#[derive(ViolationMetadata)]
#[violation_metadata(preview_since = "NEXT_RUFF_VERSION", category = Category::Correctness)]
pub(crate) struct AirflowDateInAssetDag {
    variable: String,
}

impl Violation for AirflowDateInAssetDag {
    #[derive_message_formats]
    fn message(&self) -> String {
        let Self { variable } = self;
        format!("Template variable `{variable}` is unavailable in asset-triggered Dag runs")
    }
}

/// AIR008
pub(crate) fn date_in_asset_dag(checker: &Checker, call: &ExprCall) {
    let semantic = checker.semantic();
    if !semantic.seen_module(Modules::AIRFLOW) {
        return;
    }

    match (
        semantic.current_scope().kind,
        semantic.current_statement_parent(),
    ) {
        (ScopeKind::Module, Some(Stmt::With(with))) => {
            let Some(command) = call.arguments.find_keyword("bash_command") else {
                return;
            };
            let Expr::StringLiteral(command) = &command.value else {
                return;
            };
            let [item] = with.items.as_slice() else {
                return;
            };
            let Expr::Call(dag) = &item.context_expr else {
                return;
            };
            if !semantic.matches_qualified_name(
                &call.func,
                &[
                    "airflow",
                    "providers",
                    "standard",
                    "operators",
                    "bash",
                    "BashOperator",
                ],
            ) || !call.arguments.args.is_empty()
                || call
                    .arguments
                    .keywords
                    .iter()
                    .any(|kw| matches!(kw.arg.as_deref(), None | Some("dag")))
                || !semantic.matches_qualified_name(&dag.func, &["airflow", "sdk", "DAG"])
                || !is_asset_schedule(dag, semantic)
            {
                return;
            }

            // BashOperator treats these suffixes as references to template files.
            let value = command.value.to_str();
            if !value.ends_with(".sh") && !value.ends_with(".bash") {
                check_template(checker, command);
            }
        }
        (ScopeKind::Function(_), Some(Stmt::FunctionDef(function))) => {
            let [decorator] = function.decorator_list.as_slice() else {
                return;
            };
            let Expr::Call(dag) = &decorator.expression else {
                return;
            };
            if !semantic
                .resolve_qualified_name(&dag.func)
                .is_some_and(|name| {
                    matches!(name.segments(), ["airflow", "sdk" | "decorators", "dag"])
                })
                || !is_local_task(call, semantic)
                || call
                    .arguments
                    .iter_source_order()
                    .any(ArgOrKeyword::is_variadic)
                || !is_asset_schedule(dag, semantic)
            {
                return;
            }

            // TaskFlow renders both op_args and op_kwargs before invoking the function.
            for argument in call.arguments.iter_source_order() {
                if let Expr::StringLiteral(template) = argument.value() {
                    check_template(checker, template);
                }
            }
        }
        _ => {}
    }
}

fn is_local_task(call: &ExprCall, semantic: &SemanticModel) -> bool {
    let Expr::Name(name) = &*call.func else {
        return false;
    };
    let Some(id) = semantic.only_binding(name) else {
        return false;
    };
    let binding = semantic.binding(id);
    if !semantic.is_current_scope(binding.scope) {
        return false;
    }
    let Some(Stmt::FunctionDef(task)) = binding.statement(semantic) else {
        return false;
    };
    let [decorator] = task.decorator_list.as_slice() else {
        return false;
    };
    let target = match &decorator.expression {
        Expr::Call(call) if call.arguments.is_empty() => &*call.func,
        expr => expr,
    };
    semantic
        .resolve_qualified_name(target)
        .is_some_and(|name| matches!(name.segments(), ["airflow", "sdk" | "decorators", "task"]))
}

fn is_asset_schedule(dag: &ExprCall, semantic: &SemanticModel) -> bool {
    if dag.arguments.args.iter().any(Expr::is_starred_expr)
        || dag.arguments.keywords.iter().any(|kw| {
            matches!(
                kw.arg.as_deref(),
                None | Some(
                    "user_defined_macros"
                        | "user_defined_filters"
                        | "template_undefined"
                        | "jinja_environment_kwargs"
                        | "render_template_as_native_obj"
                )
            )
        })
    {
        return false;
    }

    let Some(schedule) = dag.arguments.find_keyword("schedule") else {
        return false;
    };
    let Expr::List(assets) = &schedule.value else {
        return false;
    };
    !assets.elts.is_empty() && assets.elts.iter().all(|asset| is_asset(asset, semantic))
}

fn is_asset(expr: &Expr, semantic: &SemanticModel) -> bool {
    let value = match expr {
        Expr::Name(name) => semantic
            .only_binding(name)
            .and_then(|id| typing::find_binding_value(semantic.binding(id), semantic)),
        _ => Some(expr),
    };
    let Some(Expr::Call(call)) = value else {
        return false;
    };
    semantic.matches_qualified_name(&call.func, &["airflow", "sdk", "Asset"])
}

fn check_template(checker: &Checker, template: &ExprStringLiteral) {
    if let Some(variable) = date_variable(template.value.to_str()) {
        checker.report_diagnostic(
            AirflowDateInAssetDag {
                variable: variable.to_string(),
            },
            template.range(),
        );
    }
}

/// Returns the first date variable in a template containing only bare Jinja names.
fn date_variable(mut template: &str) -> Option<&str> {
    // Blocks can guard or define a name, and comments can contain template syntax.
    if template.contains("{%") || template.contains("{#") {
        return None;
    }

    let mut date = None;
    while let Some((_, expression)) = template.split_once("{{") {
        let (name, rest) = expression.split_once("}}")?;
        let name = name.trim();
        if !is_identifier(name) {
            return None;
        }
        if matches!(
            name,
            "logical_date"
                | "ds"
                | "ds_nodash"
                | "ts"
                | "ts_nodash"
                | "ts_nodash_with_tz"
                | "data_interval_start"
                | "data_interval_end"
        ) {
            date.get_or_insert(name);
        }
        template = rest;
    }
    date
}
