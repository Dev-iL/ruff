use ruff_macros::{ViolationMetadata, derive_message_formats};
use ruff_python_ast::helpers::{ReturnStatementVisitor, is_const_true};
use ruff_python_ast::statement_visitor::StatementVisitor;
use ruff_python_ast::{Expr, ExprUnaryOp, StmtFunctionDef, UnaryOp};
use ruff_python_semantic::Modules;
use ruff_text_size::Ranged;

use crate::Violation;
use crate::checkers::ast::Checker;
use crate::codes::Category;

/// ## What it does
/// Checks for literal return values that Airflow cannot split into multiple
/// `XComs` in functions decorated with `@task(multiple_outputs=True)`.
///
/// ## Why is this bad?
/// Airflow splits a non-`None` result into one `XCom` per key. The result must
/// be a mapping with string keys. A direct call to the function can succeed
/// even though the task fails when Airflow tries to push the result.
///
/// Return a mapping if downstream tasks need individual keys. To store the
/// entire result as a single `XCom`, set `multiple_outputs=False`.
///
/// ## Example
/// ```python
/// from airflow.sdk import task
///
///
/// @task(multiple_outputs=True)
/// def stats():
///     return [("rows", 3)]
/// ```
///
/// Use instead:
/// ```python
/// from airflow.sdk import task
///
///
/// @task(multiple_outputs=True)
/// def stats():
///     return {"rows": 3}
/// ```
///
/// ## Known problems
/// The rule assumes that `XCom` pushes are enabled by default. It cannot see
/// settings inherited from a Dag or changed by `.override()`. Iterated tasks
/// can also ignore `multiple_outputs`.
#[derive(ViolationMetadata)]
#[violation_metadata(preview_since = "NEXT_RUFF_VERSION", category = Category::Suspicious)]
pub(crate) enum AirflowTaskInvalidMultipleOutputs {
    NonMapping,
    NonStringKey,
}

impl Violation for AirflowTaskInvalidMultipleOutputs {
    #[derive_message_formats]
    fn message(&self) -> String {
        match self {
            Self::NonMapping => {
                "Task with `multiple_outputs=True` must return a mapping or `None`".to_string()
            }
            Self::NonStringKey => {
                "Task with `multiple_outputs=True` must use string keys".to_string()
            }
        }
    }
}

/// AIR203
pub(crate) fn task_invalid_multiple_outputs(checker: &Checker, function_def: &StmtFunctionDef) {
    let semantic = checker.semantic();
    if !semantic.seen_module(Modules::AIRFLOW) {
        return;
    }

    // Other decorators can transform the return value before it reaches XCom.
    let [decorator] = function_def.decorator_list.as_slice() else {
        return;
    };
    let Expr::Call(call) = &decorator.expression else {
        return;
    };
    let mut multiple_outputs = false;
    for keyword in &call.arguments.keywords {
        match keyword.arg.as_deref() {
            Some("multiple_outputs") => multiple_outputs = is_const_true(&keyword.value),
            Some("do_xcom_push") if !is_const_true(&keyword.value) => return,
            // An unpacked keyword or a task default can disable XCom pushes.
            None | Some("default_args") => return,
            _ => {}
        }
    }
    if !multiple_outputs
        || !semantic
            .resolve_qualified_name(&call.func)
            .is_some_and(|name| {
                matches!(name.segments(), ["airflow", "sdk" | "decorators", "task"])
            })
    {
        return;
    }

    let mut visitor = ReturnStatementVisitor::default();
    visitor.visit_body(&function_def.body);
    for value in visitor
        .returns
        .iter()
        .filter_map(|ret| ret.value.as_deref())
    {
        if let Expr::Dict(dict) = value {
            for key in dict.iter_keys().flatten() {
                if is_literal(key) && !key.is_string_literal_expr() {
                    checker.report_diagnostic(
                        AirflowTaskInvalidMultipleOutputs::NonStringKey,
                        key.range(),
                    );
                }
            }
        } else if is_literal(value) && !value.is_none_literal_expr() {
            checker.report_diagnostic(AirflowTaskInvalidMultipleOutputs::NonMapping, value.range());
        }
    }
}

fn is_literal(expr: &Expr) -> bool {
    expr.is_literal_expr()
        || matches!(expr, Expr::Tuple(_) | Expr::List(_) | Expr::Set(_))
        || matches!(expr, Expr::UnaryOp(ExprUnaryOp {
            op: UnaryOp::UAdd | UnaryOp::USub, operand, ..
        }) if operand.is_number_literal_expr())
}
