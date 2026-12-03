// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::process::Command;
use std::sync::Arc;

use datafusion_common::DFSchema;
use datafusion_expr::logical_plan::{EmptyRelation, LogicalPlan, LogicalPlanBuilder};
use datafusion_proto::bytes::logical_plan_to_bytes;

const CHILD_ENV: &str = "DATAFUSION_PROTO_ISSUE_23823_CHILD";
const ALIAS_DEPTH_ENV: &str = "DATAFUSION_PROTO_ISSUE_23823_ALIAS_DEPTH";
const TWO_MIB_TEST_NAME: &str =
    "cases::stack_safety::logical_plan_serialization_fits_a_two_mib_stack";
#[cfg(feature = "recursive_protection")]
const GROWABLE_STACK_TEST_NAME: &str =
    "cases::stack_safety::deeply_nested_logical_plan_serialization_uses_a_growable_stack";

fn deeply_aliased_plan(alias_depth: usize) -> LogicalPlan {
    let mut plan = LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::new(DFSchema::empty()),
    });

    for level in 0..alias_depth {
        plan = LogicalPlanBuilder::from(plan)
            .alias(format!("level_{level}"))
            .unwrap()
            .build()
            .unwrap();
    }

    plan
}

fn serialize_on_two_mib_stack(alias_depth: usize) {
    let plan = deeply_aliased_plan(alias_depth);
    std::thread::Builder::new()
        .name("two-megabyte-stack".into())
        .stack_size(2 * 1024 * 1024)
        .spawn(move || logical_plan_to_bytes(&plan).unwrap())
        .unwrap()
        .join()
        .unwrap();
}

fn run_in_child(test_name: &str, alias_depth: usize) {
    run_in_child_with(test_name, alias_depth, serialize_on_two_mib_stack);
}

fn run_in_child_with(test_name: &str, alias_depth: usize, run: fn(usize)) {
    if std::env::var_os(CHILD_ENV).is_some() {
        let alias_depth = std::env::var(ALIAS_DEPTH_ENV).unwrap().parse().unwrap();
        run(alias_depth);
        return;
    }

    // A native stack overflow aborts the process. Re-run this exact test in a
    // child process so a regression produces a normal test failure.
    let output = Command::new(std::env::current_exe().unwrap())
        .args(["--exact", test_name, "--nocapture"])
        .env(CHILD_ENV, "1")
        .env(ALIAS_DEPTH_ENV, alias_depth.to_string())
        .output()
        .unwrap();

    assert!(
        output.status.success(),
        "child process failed with status {}\nstdout:\n{}\nstderr:\n{}",
        output.status,
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr),
    );
}

#[test]
fn logical_plan_serialization_fits_a_two_mib_stack() {
    // Ten aliases reproduce #23823. Use 100 to provide a safety margin while
    // verifying the dispatcher reduction without runtime stack growth.
    run_in_child(TWO_MIB_TEST_NAME, 100);
}

#[cfg(feature = "recursive_protection")]
#[test]
fn deeply_nested_logical_plan_serialization_uses_a_growable_stack() {
    // This depth exceeds the 2 MiB thread stack without recursive protection,
    // exercising the `recursive` stack-growth checkpoint.
    run_in_child(GROWABLE_STACK_TEST_NAME, 2_000);
}

// Logical plan deserialization (#26737): nested nodes go through
// `try_into_logical_plan` recursively, so a deep plan needs the same
// stack-growth checkpoint as serialization.
#[cfg(feature = "recursive_protection")]
mod deserialization {
    use datafusion_execution::TaskContext;
    use datafusion_proto::logical_plan::{AsLogicalPlan, DefaultLogicalExtensionCodec};
    use datafusion_proto::protobuf::LogicalPlanNode;

    use super::{deeply_aliased_plan, run_in_child_with};

    const TEST_NAME: &str = "cases::stack_safety::deserialization::deeply_nested_logical_plan_deserialization_uses_a_growable_stack";

    fn deserialize_on_two_mib_stack(alias_depth: usize) {
        let plan = deeply_aliased_plan(alias_depth);
        std::thread::Builder::new()
            .name("two-megabyte-stack".into())
            .stack_size(2 * 1024 * 1024)
            .spawn(move || {
                // Convert to and from the proto struct directly, skipping the
                // byte encoding, so prost's decode recursion limit (100 levels)
                // does not cap the depth.
                let codec = DefaultLogicalExtensionCodec {};
                let proto =
                    LogicalPlanNode::try_from_logical_plan(&plan, &codec).unwrap();
                proto
                    .try_into_logical_plan(&TaskContext::default(), &codec)
                    .unwrap();
            })
            .unwrap()
            .join()
            .unwrap();
    }

    #[test]
    fn deeply_nested_logical_plan_deserialization_uses_a_growable_stack() {
        // This depth exceeds the 2 MiB thread stack without recursive protection,
        // exercising the `recursive` stack-growth checkpoint.
        run_in_child_with(TEST_NAME, 2_000, deserialize_on_two_mib_stack);
    }
}

#[cfg(feature = "recursive_protection")]
mod physical_plan {
    use std::sync::Arc;

    use datafusion::arrow::datatypes::Schema;
    use datafusion::logical_expr::Operator;
    use datafusion::physical_plan::ExecutionPlan;
    use datafusion::physical_plan::empty::EmptyExec;
    use datafusion::physical_plan::expressions::{binary, lit};
    use datafusion::physical_plan::limit::LocalLimitExec;
    use datafusion_execution::TaskContext;
    use datafusion_proto::physical_plan::from_proto::parse_physical_expr;
    use datafusion_proto::physical_plan::to_proto::serialize_physical_expr;
    use datafusion_proto::physical_plan::{
        AsExecutionPlan, DefaultPhysicalExtensionCodec,
    };
    use datafusion_proto::protobuf::PhysicalPlanNode;

    use super::run_in_child_with;

    #[test]
    fn deeply_nested_physical_plan_roundtrip_uses_a_growable_stack() {
        run_in_child_with(
            "cases::stack_safety::physical_plan::deeply_nested_physical_plan_roundtrip_uses_a_growable_stack",
            2_000,
            |depth| {
                let mut plan: Arc<dyn ExecutionPlan> =
                    Arc::new(EmptyExec::new(Arc::new(Schema::empty())));
                for _ in 0..depth {
                    plan = Arc::new(LocalLimitExec::new(plan, 10));
                }

                std::thread::Builder::new()
                    .name("two-megabyte-stack".into())
                    .stack_size(2 * 1024 * 1024)
                    .spawn(move || {
                        let codec = DefaultPhysicalExtensionCodec {};
                        let proto =
                            PhysicalPlanNode::try_from_physical_plan(plan, &codec)
                                .unwrap();
                        let decoded = proto
                            .try_into_physical_plan(&TaskContext::default(), &codec)
                            .unwrap();

                        let mut actual_depth = 0;
                        let mut cur = Arc::clone(&decoded);
                        while let Some(&child) = cur.children().first() {
                            actual_depth += 1;
                            cur = Arc::clone(child);
                        }
                        assert_eq!(actual_depth, depth);
                    })
                    .unwrap()
                    .join()
                    .unwrap();
            },
        );
    }

    #[test]
    fn deeply_nested_physical_expr_roundtrip_uses_a_growable_stack() {
        run_in_child_with(
            "cases::stack_safety::physical_plan::deeply_nested_physical_expr_roundtrip_uses_a_growable_stack",
            2_000,
            |depth| {
                let schema = Arc::new(Schema::empty());
                let mut expr = lit(0_i64);
                for _ in 0..depth {
                    expr = binary(expr, Operator::Plus, lit(1_i64), &schema).unwrap();
                }

                std::thread::Builder::new()
                    .name("two-megabyte-stack".into())
                    .stack_size(2 * 1024 * 1024)
                    .spawn(move || {
                        let codec = DefaultPhysicalExtensionCodec {};
                        let proto = serialize_physical_expr(&expr, &codec).unwrap();
                        let decoded = parse_physical_expr(
                            &proto,
                            &TaskContext::default(),
                            &schema,
                            &codec,
                        )
                        .unwrap();
                        assert_eq!(
                            decoded.data_type(&schema).unwrap(),
                            expr.data_type(&schema).unwrap()
                        );
                    })
                    .unwrap()
                    .join()
                    .unwrap();
            },
        );
    }
}
