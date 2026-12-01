// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: See the NOTICE file distributed with this work for additional information regarding copyright ownership
// SPDX-FileContributor: Licensed to the Apache Software Foundation (ASF) under one or more contributor license agreements

use std::collections::HashMap;
use std::sync::Arc;

use arrow::compute::SortOptions;
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::datasource::listing::PartitionedFile;
use datafusion::datasource::memory::MemorySourceConfig;
use datafusion::datasource::physical_plan::{CsvSource, ParquetSource};
use datafusion::datasource::source::DataSourceExec;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use datafusion_common::config::{ConfigOptions, CsvOptions};
use datafusion_common::metadata::FieldMetadata;
use datafusion_common::{
    JoinSide, JoinType, NullEquality, Result, ScalarValue, assert_batches_eq,
};
use datafusion_datasource::TableSchemaBuilder;
use datafusion_datasource::file_scan_config::FileScanConfigBuilder;
use datafusion_execution::object_store::ObjectStoreUrl;
use datafusion_execution::{SendableRecordBatchStream, TaskContext};
use datafusion_expr::{
    Operator, ScalarFunctionArgs, ScalarUDF, ScalarUDFImpl, Signature, Volatility,
};
use datafusion_expr_common::columnar_value::ColumnarValue;
use datafusion_functions::core::expr_fn::get_field;
use datafusion_physical_expr::expressions::{
    BinaryExpr, CaseExpr, CastExpr, Column, Literal, NegativeExpr, binary, cast, col,
};
use datafusion_physical_expr::{Distribution, Partitioning, ScalarFunctionExpr};
use datafusion_physical_expr_common::physical_expr::PhysicalExpr;
use datafusion_physical_expr_common::sort_expr::{
    OrderingRequirements, PhysicalSortExpr, PhysicalSortRequirement,
};
use datafusion_physical_optimizer::PhysicalOptimizerRule;
use datafusion_physical_optimizer::output_requirements::OutputRequirementExec;
use datafusion_physical_optimizer::projection_pushdown::ProjectionPushdown;
use datafusion_physical_plan::buffer::BufferExec;
use datafusion_physical_plan::coalesce_partitions::CoalescePartitionsExec;
use datafusion_physical_plan::coop::CooperativeExec;
use datafusion_physical_plan::filter::{FilterExec, FilterExecBuilder};
use datafusion_physical_plan::joins::utils::{ColumnIndex, JoinFilter};
use datafusion_physical_plan::joins::{
    HashJoinExec, NestedLoopJoinExec, PartitionMode, SortMergeJoinExec,
    StreamJoinPartitionMode, SymmetricHashJoinExec,
};
use datafusion_physical_plan::limit::GlobalLimitExec;
use datafusion_physical_plan::projection::{ProjectionExec, ProjectionExpr, update_expr};
use datafusion_physical_plan::repartition::RepartitionExec;
use datafusion_physical_plan::sorts::sort::SortExec;
use datafusion_physical_plan::sorts::sort_preserving_merge::SortPreservingMergeExec;
use datafusion_physical_plan::streaming::{PartitionStream, StreamingTableExec};
use datafusion_physical_plan::union::UnionExec;
use datafusion_physical_plan::{ExecutionPlan, collect, displayable};

use insta::assert_snapshot;

use crate::physical_optimizer::test_utils::OptimizationTest;
use itertools::Itertools;

/// Mocked UDF
#[derive(Debug, PartialEq, Eq, Hash)]
struct DummyUDF {
    signature: Signature,
}

impl DummyUDF {
    fn new() -> Self {
        Self {
            signature: Signature::variadic_any(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for DummyUDF {
    fn name(&self) -> &str {
        "dummy_udf"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, _arg_types: &[DataType]) -> Result<DataType> {
        Ok(DataType::Int32)
    }

    fn invoke_with_args(&self, _args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        panic!("dummy - not implemented")
    }
}

#[test]
fn test_update_matching_exprs() -> Result<()> {
    let exprs: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 3)),
            Operator::Divide,
            Arc::new(Column::new("e", 5)),
        )),
        Arc::new(CastExpr::new(
            Arc::new(Column::new("a", 3)),
            DataType::Float32,
            None,
        )),
        Arc::new(NegativeExpr::new(Arc::new(Column::new("f", 4)))),
        Arc::new(ScalarFunctionExpr::new(
            "scalar_expr",
            Arc::new(ScalarUDF::new_from_impl(DummyUDF::new())),
            vec![
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b", 1)),
                    Operator::Divide,
                    Arc::new(Column::new("c", 0)),
                )),
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("c", 0)),
                    Operator::Divide,
                    Arc::new(Column::new("b", 1)),
                )),
            ],
            Field::new("f", DataType::Int32, true).into(),
            Arc::new(ConfigOptions::default()),
        )),
        Arc::new(CaseExpr::try_new(
            Some(Arc::new(Column::new("d", 2))),
            vec![
                (
                    Arc::new(Column::new("a", 3)) as Arc<dyn PhysicalExpr>,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("d", 2)),
                        Operator::Plus,
                        Arc::new(Column::new("e", 5)),
                    )) as Arc<dyn PhysicalExpr>,
                ),
                (
                    Arc::new(Column::new("a", 3)) as Arc<dyn PhysicalExpr>,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("e", 5)),
                        Operator::Plus,
                        Arc::new(Column::new("d", 2)),
                    )) as Arc<dyn PhysicalExpr>,
                ),
            ],
            Some(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 3)),
                Operator::Modulo,
                Arc::new(Column::new("e", 5)),
            ))),
        )?),
    ];
    let child: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![
        (Arc::new(Column::new("c", 2)), "c".to_owned()),
        (Arc::new(Column::new("b", 1)), "b".to_owned()),
        (Arc::new(Column::new("d", 3)), "d".to_owned()),
        (Arc::new(Column::new("a", 0)), "a".to_owned()),
        (Arc::new(Column::new("f", 5)), "f".to_owned()),
        (Arc::new(Column::new("e", 4)), "e".to_owned()),
    ];

    let expected_exprs: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Divide,
            Arc::new(Column::new("e", 4)),
        )),
        Arc::new(CastExpr::new(
            Arc::new(Column::new("a", 0)),
            DataType::Float32,
            None,
        )),
        Arc::new(NegativeExpr::new(Arc::new(Column::new("f", 5)))),
        Arc::new(ScalarFunctionExpr::new(
            "scalar_expr",
            Arc::new(ScalarUDF::new_from_impl(DummyUDF::new())),
            vec![
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b", 1)),
                    Operator::Divide,
                    Arc::new(Column::new("c", 2)),
                )),
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("c", 2)),
                    Operator::Divide,
                    Arc::new(Column::new("b", 1)),
                )),
            ],
            Field::new("f", DataType::Int32, true).into(),
            Arc::new(ConfigOptions::default()),
        )),
        Arc::new(CaseExpr::try_new(
            Some(Arc::new(Column::new("d", 3))),
            vec![
                (
                    Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("d", 3)),
                        Operator::Plus,
                        Arc::new(Column::new("e", 4)),
                    )) as Arc<dyn PhysicalExpr>,
                ),
                (
                    Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("e", 4)),
                        Operator::Plus,
                        Arc::new(Column::new("d", 3)),
                    )) as Arc<dyn PhysicalExpr>,
                ),
            ],
            Some(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Modulo,
                Arc::new(Column::new("e", 4)),
            ))),
        )?),
    ];

    let child_exprs: Vec<ProjectionExpr> = child
        .iter()
        .map(|(expr, alias)| ProjectionExpr::new(expr.clone(), alias.clone()))
        .collect();
    for (expr, expected_expr) in exprs.into_iter().zip(expected_exprs) {
        assert!(
            update_expr(&expr, &child_exprs, true)?
                .unwrap()
                .eq(&expected_expr)
        );
    }

    Ok(())
}

#[test]
fn test_update_projected_exprs() -> Result<()> {
    let exprs: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 3)),
            Operator::Divide,
            Arc::new(Column::new("e", 5)),
        )),
        Arc::new(CastExpr::new(
            Arc::new(Column::new("a", 3)),
            DataType::Float32,
            None,
        )),
        Arc::new(NegativeExpr::new(Arc::new(Column::new("f", 4)))),
        Arc::new(ScalarFunctionExpr::new(
            "scalar_expr",
            Arc::new(ScalarUDF::new_from_impl(DummyUDF::new())),
            vec![
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b", 1)),
                    Operator::Divide,
                    Arc::new(Column::new("c", 0)),
                )),
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("c", 0)),
                    Operator::Divide,
                    Arc::new(Column::new("b", 1)),
                )),
            ],
            Field::new("f", DataType::Int32, true).into(),
            Arc::new(ConfigOptions::default()),
        )),
        Arc::new(CaseExpr::try_new(
            Some(Arc::new(Column::new("d", 2))),
            vec![
                (
                    Arc::new(Column::new("a", 3)) as Arc<dyn PhysicalExpr>,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("d", 2)),
                        Operator::Plus,
                        Arc::new(Column::new("e", 5)),
                    )) as Arc<dyn PhysicalExpr>,
                ),
                (
                    Arc::new(Column::new("a", 3)) as Arc<dyn PhysicalExpr>,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("e", 5)),
                        Operator::Plus,
                        Arc::new(Column::new("d", 2)),
                    )) as Arc<dyn PhysicalExpr>,
                ),
            ],
            Some(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 3)),
                Operator::Modulo,
                Arc::new(Column::new("e", 5)),
            ))),
        )?),
    ];
    let projected_exprs: Vec<(Arc<dyn PhysicalExpr>, String)> = vec![
        (Arc::new(Column::new("a", 3)), "a".to_owned()),
        (Arc::new(Column::new("b", 1)), "b_new".to_owned()),
        (Arc::new(Column::new("c", 0)), "c".to_owned()),
        (Arc::new(Column::new("d", 2)), "d_new".to_owned()),
        (Arc::new(Column::new("e", 5)), "e".to_owned()),
        (Arc::new(Column::new("f", 4)), "f_new".to_owned()),
    ];

    let expected_exprs: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("a", 0)),
            Operator::Divide,
            Arc::new(Column::new("e", 4)),
        )),
        Arc::new(CastExpr::new(
            Arc::new(Column::new("a", 0)),
            DataType::Float32,
            None,
        )),
        Arc::new(NegativeExpr::new(Arc::new(Column::new("f_new", 5)))),
        Arc::new(ScalarFunctionExpr::new(
            "scalar_expr",
            Arc::new(ScalarUDF::new_from_impl(DummyUDF::new())),
            vec![
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b_new", 1)),
                    Operator::Divide,
                    Arc::new(Column::new("c", 2)),
                )),
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("c", 2)),
                    Operator::Divide,
                    Arc::new(Column::new("b_new", 1)),
                )),
            ],
            Field::new("f", DataType::Int32, true).into(),
            Arc::new(ConfigOptions::default()),
        )),
        Arc::new(CaseExpr::try_new(
            Some(Arc::new(Column::new("d_new", 3))),
            vec![
                (
                    Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("d_new", 3)),
                        Operator::Plus,
                        Arc::new(Column::new("e", 4)),
                    )) as Arc<dyn PhysicalExpr>,
                ),
                (
                    Arc::new(Column::new("a", 0)) as Arc<dyn PhysicalExpr>,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("e", 4)),
                        Operator::Plus,
                        Arc::new(Column::new("d_new", 3)),
                    )) as Arc<dyn PhysicalExpr>,
                ),
            ],
            Some(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("a", 0)),
                Operator::Modulo,
                Arc::new(Column::new("e", 4)),
            ))),
        )?),
    ];

    let proj_exprs: Vec<ProjectionExpr> = projected_exprs
        .iter()
        .map(|(expr, alias)| ProjectionExpr::new(expr.clone(), alias.clone()))
        .collect();
    for (expr, expected_expr) in exprs.into_iter().zip(expected_exprs) {
        assert!(
            update_expr(&expr, &proj_exprs, false)?
                .unwrap()
                .eq(&expected_expr)
        );
    }

    Ok(())
}

fn create_simple_csv_exec() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Int32, true),
        Field::new("d", DataType::Int32, true),
        Field::new("e", DataType::Int32, true),
    ]));
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::parse("test:///").unwrap(), {
            let options = CsvOptions {
                has_header: Some(false),
                delimiter: 0,
                quote: 0,
                ..Default::default()
            };
            Arc::new(CsvSource::new(schema.clone()).with_csv_options(options))
        })
        .with_file(PartitionedFile::new("x", 100))
        .with_projection_indices(Some(vec![0, 1, 2, 3, 4]))
        .unwrap()
        .build();

    DataSourceExec::from_data_source(config)
}

fn create_projecting_csv_exec() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Int32, true),
        Field::new("d", DataType::Int32, true),
    ]));
    let config =
        FileScanConfigBuilder::new(ObjectStoreUrl::parse("test:///").unwrap(), {
            let options = CsvOptions {
                has_header: Some(false),
                delimiter: 0,
                quote: 0,
                ..Default::default()
            };
            Arc::new(CsvSource::new(schema.clone()).with_csv_options(options))
        })
        .with_file(PartitionedFile::new("x", 100))
        .with_projection_indices(Some(vec![3, 2, 1]))
        .unwrap()
        .build();

    DataSourceExec::from_data_source(config)
}

fn create_projecting_memory_exec() -> Arc<dyn ExecutionPlan> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Int32, true),
        Field::new("d", DataType::Int32, true),
        Field::new("e", DataType::Int32, true),
    ]));

    MemorySourceConfig::try_new_exec(&[], schema, Some(vec![2, 0, 3, 4])).unwrap()
}

#[test]
fn test_csv_after_projection() -> Result<()> {
    let csv = create_projecting_csv_exec();
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("b", 2)), "b"),
            ProjectionExpr::new(Arc::new(Column::new("d", 0)), "d"),
        ],
        csv.clone(),
    )?);
    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[b@2 as b, d@0 as d]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[d, c, b], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    assert_snapshot!(
        actual,
        @"DataSourceExec: file_groups={1 group: [[x]]}, projection=[b, d], file_type=csv, has_header=false"
    );

    Ok(())
}

#[test]
fn test_memory_after_projection() -> Result<()> {
    let memory = create_projecting_memory_exec();
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("d", 2)), "d"),
            ProjectionExpr::new(Arc::new(Column::new("e", 3)), "e"),
            ProjectionExpr::new(Arc::new(Column::new("a", 1)), "a"),
        ],
        memory.clone(),
    )?);
    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[d@2 as d, e@3 as e, a@1 as a]
      DataSourceExec: partitions=0, partition_sizes=[]
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    assert_snapshot!(
        actual,
        @"DataSourceExec: partitions=0, partition_sizes=[]"
    );

    assert_eq!(
        after_optimize
            .clone()
            .downcast_ref::<DataSourceExec>()
            .unwrap()
            .data_source()
            .downcast_ref::<MemorySourceConfig>()
            .unwrap()
            .projection()
            .clone()
            .unwrap(),
        vec![3, 4, 0]
    );

    Ok(())
}

#[test]
fn test_streaming_table_after_projection() -> Result<()> {
    #[derive(Debug)]
    struct DummyStreamPartition {
        schema: SchemaRef,
    }
    impl PartitionStream for DummyStreamPartition {
        fn schema(&self) -> &SchemaRef {
            &self.schema
        }
        fn execute(&self, _ctx: Arc<TaskContext>) -> SendableRecordBatchStream {
            unreachable!()
        }
    }

    let streaming_table = StreamingTableExec::try_new(
        Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
            Field::new("d", DataType::Int32, true),
            Field::new("e", DataType::Int32, true),
        ])),
        vec![Arc::new(DummyStreamPartition {
            schema: Arc::new(Schema::new(vec![
                Field::new("a", DataType::Int32, true),
                Field::new("b", DataType::Int32, true),
                Field::new("c", DataType::Int32, true),
                Field::new("d", DataType::Int32, true),
                Field::new("e", DataType::Int32, true),
            ])),
        }) as _],
        Some(&[0_usize, 2, 4, 3]),
        vec![
            [
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("e", 2)),
                    options: SortOptions::default(),
                },
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("a", 0)),
                    options: SortOptions::default(),
                },
            ]
            .into(),
            [PhysicalSortExpr {
                expr: Arc::new(Column::new("d", 3)),
                options: SortOptions::default(),
            }]
            .into(),
        ],
        true,
        None,
    )?;
    let projection = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("d", 3)), "d"),
            ProjectionExpr::new(Arc::new(Column::new("e", 2)), "e"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
        ],
        Arc::new(streaming_table) as _,
    )?) as _;

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let result = after_optimize.downcast_ref::<StreamingTableExec>().unwrap();
    assert_eq!(
        result.partition_schema(),
        &Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int32, true),
            Field::new("b", DataType::Int32, true),
            Field::new("c", DataType::Int32, true),
            Field::new("d", DataType::Int32, true),
            Field::new("e", DataType::Int32, true),
        ]))
    );
    assert_eq!(
        result.projection().clone().unwrap().to_vec(),
        vec![3_usize, 4, 0]
    );
    assert_eq!(
        result.projected_schema(),
        &Schema::new(vec![
            Field::new("d", DataType::Int32, true),
            Field::new("e", DataType::Int32, true),
            Field::new("a", DataType::Int32, true),
        ])
    );
    assert_eq!(
        result.projected_output_ordering().into_iter().collect_vec(),
        vec![
            [
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("e", 1)),
                    options: SortOptions::default(),
                },
                PhysicalSortExpr {
                    expr: Arc::new(Column::new("a", 2)),
                    options: SortOptions::default(),
                },
            ]
            .into(),
            [PhysicalSortExpr {
                expr: Arc::new(Column::new("d", 0)),
                options: SortOptions::default(),
            }]
            .into(),
        ]
    );
    assert!(result.is_infinite());

    Ok(())
}

#[test]
fn test_projection_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let child_projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c"),
            ProjectionExpr::new(Arc::new(Column::new("e", 4)), "new_e"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "new_b"),
        ],
        csv.clone(),
    )?);
    let top_projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("new_b", 3)), "new_b"),
            ProjectionExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("c", 0)),
                    Operator::Plus,
                    Arc::new(Column::new("new_e", 1)),
                )),
                "binary",
            ),
            ProjectionExpr::new(Arc::new(Column::new("new_b", 3)), "newest_b"),
        ],
        child_projection.clone(),
    )?);

    let initial = displayable(top_projection.as_ref())
        .indent(true)
        .to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[new_b@3 as new_b, c@0 + new_e@1 as binary, new_b@3 as newest_b]
      ProjectionExec: expr=[c@2 as c, e@4 as new_e, a@0 as a, b@1 as new_b]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(top_projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    assert_snapshot!(
        actual,
        @"DataSourceExec: file_groups={1 group: [[x]]}, projection=[b@1 as new_b, c@2 + e@4 as binary, b@1 as newest_b], file_type=csv, has_header=false"
    );

    Ok(())
}

#[test]
fn test_output_req_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let sort_req: Arc<dyn ExecutionPlan> = Arc::new(OutputRequirementExec::new(
        csv,
        Some(OrderingRequirements::new(
            [
                PhysicalSortRequirement::new(
                    Arc::new(Column::new("b", 1)),
                    Some(SortOptions::default()),
                ),
                PhysicalSortRequirement::new(
                    Arc::new(BinaryExpr::new(
                        Arc::new(Column::new("c", 2)),
                        Operator::Plus,
                        Arc::new(Column::new("a", 0)),
                    )),
                    Some(SortOptions::default()),
                ),
            ]
            .into(),
        )),
        Distribution::KeyPartitioned(vec![
            Arc::new(Column::new("a", 0)),
            Arc::new(Column::new("b", 1)),
        ]),
        None,
    ));
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "new_a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
        ],
        sort_req.clone(),
    )?);

    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@2 as c, a@0 as new_a, b@1 as b]
      OutputRequirementExec: order_by=[(b@1, asc), (c@2 + a@0, asc)], dist_by=KeyPartitioned[[a@0, b@1]])
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    assert_snapshot!(
        actual,
        @r"
    OutputRequirementExec: order_by=[(b@2, asc), (c@0 + new_a@1, asc)], dist_by=KeyPartitioned[[new_a@1, b@2]])
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[c, a@0 as new_a, b], file_type=csv, has_header=false
    "
    );

    let expected_reqs = OrderingRequirements::new(
        [
            PhysicalSortRequirement::new(
                Arc::new(Column::new("b", 2)),
                Some(SortOptions::default()),
            ),
            PhysicalSortRequirement::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("c", 0)),
                    Operator::Plus,
                    Arc::new(Column::new("new_a", 1)),
                )),
                Some(SortOptions::default()),
            ),
        ]
        .into(),
    );
    assert_eq!(
        after_optimize
            .downcast_ref::<OutputRequirementExec>()
            .unwrap()
            .required_input_ordering()[0]
            .clone()
            .unwrap(),
        expected_reqs
    );
    let expected_distribution: Vec<Arc<dyn PhysicalExpr>> = vec![
        Arc::new(Column::new("new_a", 1)),
        Arc::new(Column::new("b", 2)),
    ];
    if let Distribution::KeyPartitioned(vec) = after_optimize
        .downcast_ref::<OutputRequirementExec>()
        .unwrap()
        .input_distribution_requirements()
        .child_distribution(0)
        .unwrap()
        .clone()
    {
        assert!(
            vec.iter()
                .zip(expected_distribution)
                .all(|(actual, expected)| actual.eq(&expected))
        );
    } else {
        panic!("Expected KeyPartitioned distribution!");
    }

    Ok(())
}

#[test]
fn test_coalesce_partitions_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let coalesce_partitions: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(csv));
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a_new"),
            ProjectionExpr::new(Arc::new(Column::new("d", 3)), "d"),
        ],
        coalesce_partitions,
    )?);
    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[b@1 as b, a@0 as a_new, d@3 as d]
      CoalescePartitionsExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    assert_snapshot!(
        actual,
        @r"
    CoalescePartitionsExec
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[b, a@0 as a_new, d], file_type=csv, has_header=false
    "
    );

    Ok(())
}

#[test]
fn test_filter_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let predicate = Arc::new(BinaryExpr::new(
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("b", 1)),
            Operator::Minus,
            Arc::new(Column::new("a", 0)),
        )),
        Operator::Gt,
        Arc::new(BinaryExpr::new(
            Arc::new(Column::new("d", 3)),
            Operator::Minus,
            Arc::new(Column::new("a", 0)),
        )),
    ));
    let filter = Arc::new(FilterExec::try_new(predicate, csv)?);
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a_new"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
            ProjectionExpr::new(Arc::new(Column::new("d", 3)), "d"),
        ],
        filter.clone(),
    )?) as _;

    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[a@0 as a_new, b@1 as b, d@3 as d]
      FilterExec: b@1 - a@0 > d@3 - a@0
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    assert_snapshot!(
        actual,
        @r"
    FilterExec: b@1 - a_new@0 > d@2 - a_new@0
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a@0 as a_new, b, d], file_type=csv, has_header=false
    "
    );

    Ok(())
}

#[test]
fn test_join_after_projection() -> Result<()> {
    let left_csv = create_simple_csv_exec();
    let right_csv = create_simple_csv_exec();

    let join: Arc<dyn ExecutionPlan> = Arc::new(SymmetricHashJoinExec::try_new(
        left_csv,
        right_csv,
        vec![(Arc::new(Column::new("b", 1)), Arc::new(Column::new("c", 2)))],
        // b_left-(1+a_right)<=a_right+c_left
        Some(JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b_left_inter", 0)),
                    Operator::Minus,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                        Operator::Plus,
                        Arc::new(Column::new("a_right_inter", 1)),
                    )),
                )),
                Operator::LtEq,
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a_right_inter", 1)),
                    Operator::Plus,
                    Arc::new(Column::new("c_left_inter", 2)),
                )),
            )),
            vec![
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 0,
                    side: JoinSide::Right,
                },
                ColumnIndex {
                    index: 2,
                    side: JoinSide::Left,
                },
            ],
            Arc::new(Schema::new(vec![
                Field::new("b_left_inter", DataType::Int32, true),
                Field::new("a_right_inter", DataType::Int32, true),
                Field::new("c_left_inter", DataType::Int32, true),
            ])),
        )),
        &JoinType::Inner,
        NullEquality::NullEqualsNull,
        None,
        None,
        StreamJoinPartitionMode::SinglePartition,
    )?);
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c_from_left"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b_from_left"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a_from_left"),
            ProjectionExpr::new(Arc::new(Column::new("a", 5)), "a_from_right"),
            ProjectionExpr::new(Arc::new(Column::new("c", 7)), "c_from_right"),
        ],
        join,
    )?) as _;
    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@2 as c_from_left, b@1 as b_from_left, a@0 as a_from_left, a@5 as a_from_right, c@7 as c_from_right]
      SymmetricHashJoinExec: mode=SinglePartition, join_type=Inner, on=[(b@1, c@2)], filter=b_left_inter@0 - 1 + a_right_inter@1 <= a_right_inter@1 + c_left_inter@2
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    assert_snapshot!(
        actual,
        @r"
    SymmetricHashJoinExec: mode=SinglePartition, join_type=Inner, on=[(b_from_left@1, c_from_right@1)], filter=b_left_inter@0 - 1 + a_right_inter@1 <= a_right_inter@1 + c_left_inter@2
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[c@2 as c_from_left, b@1 as b_from_left, a@0 as a_from_left], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a@0 as a_from_right, c@2 as c_from_right], file_type=csv, has_header=false
    "
    );

    let expected_filter_col_ind = vec![
        ColumnIndex {
            index: 1,
            side: JoinSide::Left,
        },
        ColumnIndex {
            index: 0,
            side: JoinSide::Right,
        },
        ColumnIndex {
            index: 0,
            side: JoinSide::Left,
        },
    ];

    assert_eq!(
        expected_filter_col_ind,
        after_optimize
            .downcast_ref::<SymmetricHashJoinExec>()
            .unwrap()
            .filter()
            .unwrap()
            .column_indices()
    );

    Ok(())
}

#[test]
fn test_join_after_required_projection() -> Result<()> {
    let left_csv = create_simple_csv_exec();
    let right_csv = create_simple_csv_exec();

    let join = Arc::new(SymmetricHashJoinExec::try_new(
        left_csv,
        right_csv,
        vec![(Arc::new(Column::new("b", 1)), Arc::new(Column::new("c", 2)))],
        // b_left-(1+a_right)<=a_right+c_left
        Some(JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b_left_inter", 0)),
                    Operator::Minus,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                        Operator::Plus,
                        Arc::new(Column::new("a_right_inter", 1)),
                    )),
                )),
                Operator::LtEq,
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a_right_inter", 1)),
                    Operator::Plus,
                    Arc::new(Column::new("c_left_inter", 2)),
                )),
            )),
            vec![
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 0,
                    side: JoinSide::Right,
                },
                ColumnIndex {
                    index: 2,
                    side: JoinSide::Left,
                },
            ],
            Arc::new(Schema::new(vec![
                Field::new("b_left_inter", DataType::Int32, true),
                Field::new("a_right_inter", DataType::Int32, true),
                Field::new("c_left_inter", DataType::Int32, true),
            ])),
        )),
        &JoinType::Inner,
        NullEquality::NullEqualsNull,
        None,
        None,
        StreamJoinPartitionMode::SinglePartition,
    )?);
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("a", 5)), "a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 6)), "b"),
            ProjectionExpr::new(Arc::new(Column::new("c", 7)), "c"),
            ProjectionExpr::new(Arc::new(Column::new("d", 8)), "d"),
            ProjectionExpr::new(Arc::new(Column::new("e", 9)), "e"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c"),
            ProjectionExpr::new(Arc::new(Column::new("d", 3)), "d"),
            ProjectionExpr::new(Arc::new(Column::new("e", 4)), "e"),
        ],
        join,
    )?) as _;
    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[a@5 as a, b@6 as b, c@7 as c, d@8 as d, e@9 as e, a@0 as a, b@1 as b, c@2 as c, d@3 as d, e@4 as e]
      SymmetricHashJoinExec: mode=SinglePartition, join_type=Inner, on=[(b@1, c@2)], filter=b_left_inter@0 - 1 + a_right_inter@1 <= a_right_inter@1 + c_left_inter@2
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[a@5 as a, b@6 as b, c@7 as c, d@8 as d, e@9 as e, a@0 as a, b@1 as b, c@2 as c, d@3 as d, e@4 as e]
      SymmetricHashJoinExec: mode=SinglePartition, join_type=Inner, on=[(b@1, c@2)], filter=b_left_inter@0 - 1 + a_right_inter@1 <= a_right_inter@1 + c_left_inter@2
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );
    Ok(())
}

#[test]
fn test_nested_loop_join_after_projection() -> Result<()> {
    let left_csv = create_simple_csv_exec();
    let right_csv = create_simple_csv_exec();

    let col_left_a = col("a", &left_csv.schema())?;
    let col_right_b = col("b", &right_csv.schema())?;
    let col_left_c = col("c", &left_csv.schema())?;
    // left_a < right_b
    let filter_expr = binary(col_left_a, Operator::Lt, col_right_b, &Schema::empty())?;
    let filter_column_indices = vec![
        ColumnIndex {
            index: 0,
            side: JoinSide::Left,
        },
        ColumnIndex {
            index: 1,
            side: JoinSide::Right,
        },
        ColumnIndex {
            index: 2,
            side: JoinSide::Right,
        },
    ];
    let filter_schema = Schema::new(vec![
        Field::new("a", DataType::Int32, true),
        Field::new("b", DataType::Int32, true),
        Field::new("c", DataType::Int32, true),
    ]);

    let join = Arc::new(NestedLoopJoinExec::try_new(
        left_csv,
        right_csv,
        Some(JoinFilter::new(
            filter_expr,
            filter_column_indices,
            Arc::new(filter_schema),
        )),
        &JoinType::Inner,
        None,
    )?) as _;

    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![ProjectionExpr::new(col_left_c, "c")],
        Arc::clone(&join),
    )?) as _;
    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@2 as c]
      NestedLoopJoinExec: join_type=Inner, filter=a@0 < b@1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize_string =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;
    let after_optimize_string = displayable(after_optimize_string.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @r"
    NestedLoopJoinExec: join_type=Inner, filter=a@0 < b@1, projection=[c@2]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "

    );
    Ok(())
}

#[test]
fn test_hash_join_after_projection() -> Result<()> {
    // sql like
    // SELECT t1.c as c_from_left, t1.b as b_from_left, t1.a as a_from_left, t2.c as c_from_right FROM t1 JOIN t2 ON t1.b = t2.c WHERE t1.b - (1 + t2.a) <= t2.a + t1.c
    let left_csv = create_simple_csv_exec();
    let right_csv = create_simple_csv_exec();

    let join = Arc::new(HashJoinExec::try_new(
        left_csv,
        right_csv,
        vec![(Arc::new(Column::new("b", 1)), Arc::new(Column::new("c", 2)))],
        // b_left-(1+a_right)<=a_right+c_left
        Some(JoinFilter::new(
            Arc::new(BinaryExpr::new(
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("b_left_inter", 0)),
                    Operator::Minus,
                    Arc::new(BinaryExpr::new(
                        Arc::new(Literal::new(ScalarValue::Int32(Some(1)))),
                        Operator::Plus,
                        Arc::new(Column::new("a_right_inter", 1)),
                    )),
                )),
                Operator::LtEq,
                Arc::new(BinaryExpr::new(
                    Arc::new(Column::new("a_right_inter", 1)),
                    Operator::Plus,
                    Arc::new(Column::new("c_left_inter", 2)),
                )),
            )),
            vec![
                ColumnIndex {
                    index: 1,
                    side: JoinSide::Left,
                },
                ColumnIndex {
                    index: 0,
                    side: JoinSide::Right,
                },
                ColumnIndex {
                    index: 2,
                    side: JoinSide::Left,
                },
            ],
            Arc::new(Schema::new(vec![
                Field::new("b_left_inter", DataType::Int32, true),
                Field::new("a_right_inter", DataType::Int32, true),
                Field::new("c_left_inter", DataType::Int32, true),
            ])),
        )),
        &JoinType::Inner,
        None,
        PartitionMode::Auto,
        NullEquality::NullEqualsNothing,
        false,
    )?);
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c_from_left"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b_from_left"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a_from_left"),
            ProjectionExpr::new(Arc::new(Column::new("c", 7)), "c_from_right"),
        ],
        join.clone(),
    )?) as _;
    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@2 as c_from_left, b@1 as b_from_left, a@0 as a_from_left, c@7 as c_from_right]
      HashJoinExec: mode=Auto, join_type=Inner, on=[(b@1, c@2)], filter=b_left_inter@0 - 1 + a_right_inter@1 <= a_right_inter@1 + c_left_inter@2
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;
    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    // HashJoinExec only returns result after projection. Because there are some alias columns in the projection, the ProjectionExec is not removed.
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@0 as c_from_left, b@1 as b_from_left, a@2 as a_from_left, c@3 as c_from_right]
      HashJoinExec: mode=Auto, join_type=Inner, on=[(b@1, c@2)], filter=b_left_inter@0 - 1 + a_right_inter@1 <= a_right_inter@1 + c_left_inter@2, projection=[c@2, b@1, a@0, c@7]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let projection = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c"),
            ProjectionExpr::new(Arc::new(Column::new("c", 7)), "c"),
        ],
        join.clone(),
    )?);

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;
    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    // Comparing to the previous result, this projection don't have alias columns either change the order of output fields. So the ProjectionExec is removed.
    assert_snapshot!(
        actual,
        @r"
    HashJoinExec: mode=Auto, join_type=Inner, on=[(b@1, c@2)], filter=b_left_inter@0 - 1 + a_right_inter@1 <= a_right_inter@1 + c_left_inter@2, projection=[a@0, b@1, c@2, c@7]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    Ok(())
}

#[test]
fn test_repartition_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let repartition = Arc::new(RepartitionExec::try_new(
        csv,
        Partitioning::Hash(
            vec![
                Arc::new(Column::new("a", 0)),
                Arc::new(Column::new("b", 1)),
                Arc::new(Column::new("d", 3)),
            ],
            6,
        ),
    )?);
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b_new"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
            ProjectionExpr::new(Arc::new(Column::new("d", 3)), "d_new"),
        ],
        repartition,
    )?) as _;
    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[b@1 as b_new, a@0 as a, d@3 as d_new]
      RepartitionExec: partitioning=Hash([a@0, b@1, d@3], 6), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @r"
    RepartitionExec: partitioning=Hash([a@1, b_new@0, d_new@2], 6), input_partitions=1
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[b@1 as b_new, a, d@3 as d_new], file_type=csv, has_header=false
    "
    );

    assert_eq!(
        after_optimize
            .downcast_ref::<RepartitionExec>()
            .unwrap()
            .partitioning()
            .clone(),
        Partitioning::Hash(
            vec![
                Arc::new(Column::new("a", 1)),
                Arc::new(Column::new("b_new", 0)),
                Arc::new(Column::new("d_new", 2)),
            ],
            6,
        ),
    );

    Ok(())
}

#[test]
fn test_sort_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let sort_exec = SortExec::new(
        [
            PhysicalSortExpr::new_default(Arc::new(Column::new("b", 1))),
            PhysicalSortExpr::new_default(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c", 2)),
                Operator::Plus,
                Arc::new(Column::new("a", 0)),
            ))),
        ]
        .into(),
        csv,
    );
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "new_a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
        ],
        Arc::new(sort_exec),
    )?) as _;

    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@2 as c, a@0 as new_a, b@1 as b]
      SortExec: expr=[b@1 ASC, c@2 + a@0 ASC], preserve_partitioning=[false]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @r"
    SortExec: expr=[b@2 ASC, c@0 + new_a@1 ASC], preserve_partitioning=[false]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[c, a@0 as new_a, b], file_type=csv, has_header=false
    "
    );

    Ok(())
}

#[test]
fn test_sort_preserving_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let sort_exec = SortPreservingMergeExec::new(
        [
            PhysicalSortExpr::new_default(Arc::new(Column::new("b", 1))),
            PhysicalSortExpr::new_default(Arc::new(BinaryExpr::new(
                Arc::new(Column::new("c", 2)),
                Operator::Plus,
                Arc::new(Column::new("a", 0)),
            ))),
        ]
        .into(),
        csv,
    );
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "new_a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
        ],
        Arc::new(sort_exec),
    )?) as _;

    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@2 as c, a@0 as new_a, b@1 as b]
      SortPreservingMergeExec: [b@1 ASC, c@2 + a@0 ASC]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @r"
    SortPreservingMergeExec: [b@2 ASC, c@0 + new_a@1 ASC]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[c, a@0 as new_a, b], file_type=csv, has_header=false
    "
    );

    Ok(())
}

#[test]
fn test_union_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let union = UnionExec::try_new(vec![csv.clone(), csv.clone(), csv])?;
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "new_a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
        ],
        union.clone(),
    )?) as _;

    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@2 as c, a@0 as new_a, b@1 as b]
      UnionExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @r"
    UnionExec
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[c, a@0 as new_a, b], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[c, a@0 as new_a, b], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[c, a@0 as new_a, b], file_type=csv, has_header=false
    "
    );

    Ok(())
}

/// Returns a DataSourceExec that scans a file with (int_col, string_col)
/// and has a partitioning column partition_col (Utf8)
fn partitioned_data_source() -> Arc<DataSourceExec> {
    let file_schema = Arc::new(Schema::new(vec![
        Field::new("int_col", DataType::Int32, true),
        Field::new("string_col", DataType::Utf8, true),
    ]));

    let options = CsvOptions {
        has_header: Some(false),
        delimiter: b',',
        quote: b'"',
        ..Default::default()
    };
    let table_schema = TableSchemaBuilder::from(&file_schema)
        .with_table_partition_cols(vec![Arc::new(Field::new(
            "partition_col",
            DataType::Utf8,
            true,
        ))])
        .build();
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("test:///").unwrap(),
        Arc::new(CsvSource::new(table_schema).with_csv_options(options)),
    )
    .with_file(PartitionedFile::new("x", 100))
    .with_projection_indices(Some(vec![0, 1, 2]))
    .unwrap()
    .build();

    DataSourceExec::from_data_source(config)
}

#[test]
fn test_partition_col_projection_pushdown() -> Result<()> {
    let source = partitioned_data_source();
    let partitioned_schema = source.schema();

    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(
                col("string_col", partitioned_schema.as_ref())?,
                "string_col",
            ),
            ProjectionExpr::new(
                col("partition_col", partitioned_schema.as_ref())?,
                "partition_col",
            ),
            ProjectionExpr::new(col("int_col", partitioned_schema.as_ref())?, "int_col"),
        ],
        source,
    )?);

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @"DataSourceExec: file_groups={1 group: [[x]]}, projection=[string_col, partition_col, int_col], file_type=csv, has_header=false"
    );

    Ok(())
}

#[test]
fn test_partition_col_projection_pushdown_expr() -> Result<()> {
    let source = partitioned_data_source();
    let partitioned_schema = source.schema();

    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(
                col("string_col", partitioned_schema.as_ref())?,
                "string_col",
            ),
            ProjectionExpr::new(
                // CAST(partition_col, Utf8View)
                cast(
                    col("partition_col", partitioned_schema.as_ref())?,
                    partitioned_schema.as_ref(),
                    DataType::Utf8View,
                )?,
                "partition_col",
            ),
            ProjectionExpr::new(col("int_col", partitioned_schema.as_ref())?, "int_col"),
        ],
        source,
    )?);

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @"DataSourceExec: file_groups={1 group: [[x]]}, projection=[string_col, CAST(partition_col@2 AS Utf8View) as partition_col, int_col], file_type=csv, has_header=false"
    );

    Ok(())
}

#[test]
fn test_cooperative_exec_after_projection() -> Result<()> {
    let csv = create_simple_csv_exec();
    let cooperative: Arc<dyn ExecutionPlan> = Arc::new(CooperativeExec::new(csv));
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
        ],
        cooperative,
    )?);

    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();

    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[a@0 as a, b@1 as b]
      CooperativeExec
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;

    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    // Projection should be pushed down through CooperativeExec
    assert_snapshot!(
        actual,
        @r"
    CooperativeExec
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b], file_type=csv, has_header=false
    "
    );

    Ok(())
}

#[test]
fn test_hash_join_empty_projection_embeds() -> Result<()> {
    let left_csv = create_simple_csv_exec();
    let right_csv = create_simple_csv_exec();

    let join = Arc::new(HashJoinExec::try_new(
        left_csv,
        right_csv,
        vec![(Arc::new(Column::new("a", 0)), Arc::new(Column::new("a", 0)))],
        None,
        &JoinType::Right,
        None,
        PartitionMode::CollectLeft,
        NullEquality::NullEqualsNothing,
        false,
    )?);

    // Empty projection: no columns needed from the join output
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![] as Vec<ProjectionExpr>,
        join,
    )?);

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;
    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();

    // The empty projection should be embedded into the HashJoinExec,
    // resulting in projection=[] on the join and no ProjectionExec wrapper.
    assert_snapshot!(
        actual,
        @r"
    HashJoinExec: mode=CollectLeft, join_type=Right, on=[(a@0, a@0)], projection=[]
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    Ok(())
}

/// Regression test for <https://github.com/apache/datafusion/issues/21459>
///
/// When a `ProjectionExec` sits on top of a `FilterExec` that already carries
/// an embedded projection, the `ProjectionPushdown` optimizer must not panic.
///
/// Before the fix, `FilterExecBuilder::from(self)` copied stale projection
/// indices (e.g. `[0, 1, 2]`). After swapping, the new input was narrower
/// (2 columns), so `.build()` panicked with "project index out of bounds".
#[test]
fn test_filter_with_embedded_projection_after_projection() -> Result<()> {
    // DataSourceExec: [a, b, c, d, e]
    let csv = create_simple_csv_exec();

    // FilterExec: a > 0, projection=[0, 1, 2] → output: [a, b, c]
    let predicate = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("a", 0)),
        Operator::Gt,
        Arc::new(Literal::new(ScalarValue::Int32(Some(0)))),
    ));
    let filter: Arc<dyn ExecutionPlan> = Arc::new(
        FilterExecBuilder::new(predicate, csv)
            .apply_projection(Some(vec![0, 1, 2]))?
            .build()?,
    );

    // ProjectionExec: narrows [a, b, c] → [a, b]
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "b"),
        ],
        filter,
    )?);

    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[a@0 as a, b@1 as b]
      FilterExec: a@0 > 0, projection=[a@0, b@1, c@2]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    // This must not panic
    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;
    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @r"
    FilterExec: a@0 > 0
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b], file_type=csv, has_header=false
    "
    );

    Ok(())
}

/// Same as above, but the outer ProjectionExec also renames columns.
/// Ensures the rename is preserved after the projection pushdown swap.
#[test]
fn test_filter_with_embedded_projection_after_renaming_projection() -> Result<()> {
    let csv = create_simple_csv_exec();

    // FilterExec: b > 10, projection=[0, 1, 2, 3] → output: [a, b, c, d]
    let predicate = Arc::new(BinaryExpr::new(
        Arc::new(Column::new("b", 1)),
        Operator::Gt,
        Arc::new(Literal::new(ScalarValue::Int32(Some(10)))),
    ));
    let filter: Arc<dyn ExecutionPlan> = Arc::new(
        FilterExecBuilder::new(predicate, csv)
            .apply_projection(Some(vec![0, 1, 2, 3]))?
            .build()?,
    );

    // ProjectionExec: [a as x, b as y] — narrows and renames
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "x"),
            ProjectionExpr::new(Arc::new(Column::new("b", 1)), "y"),
        ],
        filter,
    )?);

    let initial = displayable(projection.as_ref()).indent(true).to_string();
    let actual = initial.trim();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[a@0 as x, b@1 as y]
      FilterExec: b@1 > 10, projection=[a@0, b@1, c@2, d@3]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;
    let after_optimize_string = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string();
    let actual = after_optimize_string.trim();
    assert_snapshot!(
        actual,
        @r"
    FilterExec: y@1 > 10
      DataSourceExec: file_groups={1 group: [[x]]}, projection=[a@0 as x, b@1 as y], file_type=csv, has_header=false
    "
    );

    Ok(())
}

#[test]
fn test_sort_merge_join_interleaved_projection_embeds() -> Result<()> {
    // SELECT t1.c, t2.c, t1.a FROM t1 JOIN t2 ON t1.b = t2.c
    // Taking a column from each side in turn leaves the sides interleaved, which
    // cannot be pushed into the children, so the join applies it itself.
    let join = Arc::new(SortMergeJoinExec::try_new(
        create_simple_csv_exec(),
        create_simple_csv_exec(),
        vec![(Arc::new(Column::new("b", 1)), Arc::new(Column::new("c", 2)))],
        None,
        JoinType::Inner,
        vec![SortOptions::default()],
        NullEquality::NullEqualsNothing,
    )?);
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr::new(Arc::new(Column::new("c", 2)), "c_from_left"),
            ProjectionExpr::new(Arc::new(Column::new("c", 7)), "c_from_right"),
            ProjectionExpr::new(Arc::new(Column::new("a", 0)), "a_from_left"),
        ],
        join,
    )?);

    let after_optimize =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::new())?;
    let actual = displayable(after_optimize.as_ref())
        .indent(true)
        .to_string()
        .trim()
        .to_string();
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[c@0 as c_from_left, c@1 as c_from_right, a@2 as a_from_left]
      SortMergeJoinExec: join_type=Inner, on=[(b@1, c@2)], projection=[c@2, c@7, a@0]
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[a, b, c, d, e], file_type=csv, has_header=false
    "
    );

    Ok(())
}

/// Splitting a projection rebuilds it, so it has to carry over the metadata the
/// planner attached; otherwise the rule's schema check fails the whole query.
/// Mirrors `keeps_metadata_of_constant_input` in `eliminate_constant_join`, but
/// over Parquet, because only a source that absorbs the leaf projection makes
/// the split fire at all.
#[tokio::test]
async fn split_keeps_field_metadata() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("leaf_split_metadata.parquet");
    let path = path.to_str().expect("temp path is not utf-8");

    let ctx = SessionContext::new();
    // Below the five rows, so `EnsureRequirements` inserts the repartition that
    // the split needs.
    ctx.sql("SET datafusion.execution.batch_size = 2").await?;
    ctx.sql("SET datafusion.execution.target_partitions = 4")
        .await?;
    ctx.sql(&format!(
        "COPY (SELECT column1 AS id, column2 AS s FROM VALUES \
           (1, {{value: 100}}), (2, {{value: 200}}), (3, {{value: 150}}), \
           (4, {{value: 300}}), (5, {{value: 250}})) \
         TO '{path}' STORED AS PARQUET"
    ))
    .await?
    .collect()
    .await?;
    ctx.register_parquet("t", path, ParquetReadOptions::default())
        .await?;

    let metadata =
        FieldMetadata::from(HashMap::from([("k".to_string(), "v".to_string())]));
    let df = ctx.table("t").await?.select(vec![
        get_field(datafusion_expr::col("s"), "value")
            .alias_with_metadata("v", Some(metadata)),
        (datafusion_expr::col("id") + datafusion_expr::lit(1i64)).alias("w"),
    ])?;

    // The physical plan is what the rule rewrites, so the assertion has to come
    // from it rather than from the DataFrame's logical schema.
    let plan = df.create_physical_plan().await?;
    assert_eq!(
        plan.schema().field(0).metadata().get("k"),
        Some(&"v".to_string())
    );

    Ok(())
}

/// The split only handles round robin partitioning, because hash and range keys
/// reference columns by index and would have to be remapped against the
/// rewritten child schema. No SQL reaches this shape, so the test builds it:
/// above a join, the leaf is already extracted into its own projection below the
/// join, and nothing else puts a projection on a hash repartition.
#[tokio::test]
async fn split_declines_hash_repartition() -> Result<()> {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(
            "s",
            DataType::Struct(vec![Field::new("value", DataType::Int64, true)].into()),
            true,
        ),
    ]));
    // Parquet absorbs a leaf projection, so the split would commit here if the
    // partitioning check did not stop it first.
    let hash = Arc::new(RepartitionExec::try_new(
        parquet_scan(&schema),
        Partitioning::Hash(vec![col("id", &schema)?], 4),
    )?);

    let leaf: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        "get_field",
        datafusion_functions::core::get_field(),
        vec![
            col("s", &schema)?,
            Arc::new(Literal::new(ScalarValue::from("value"))),
        ],
        Arc::new(Field::new("v", DataType::Int64, true)),
        Arc::new(ConfigOptions::default()),
    ));
    let projection: Arc<dyn ExecutionPlan> = Arc::new(ProjectionExec::try_new(
        vec![
            ProjectionExpr {
                expr: leaf,
                alias: "v".to_string(),
            },
            ProjectionExpr {
                expr: binary(
                    col("id", &schema)?,
                    Operator::Plus,
                    Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
                    &schema,
                )?,
                alias: "w".to_string(),
            },
        ],
        hash,
    )?);

    let optimized = ProjectionPushdown::new()
        .optimize(Arc::clone(&projection), &ConfigOptions::default())?;
    let actual = displayable(optimized.as_ref())
        .indent(true)
        .to_string()
        .trim()
        .to_string();

    // Unchanged. Without the check the scan absorbs the leaf and the hash keys
    // are left indexing the old schema.
    assert_snapshot!(
        actual,
        @r"
    ProjectionExec: expr=[get_field(s@1, value) as v, id@0 + 1 as w]
      RepartitionExec: partitioning=Hash([id@0], 4), input_partitions=1
        DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, s], file_type=parquet
    "
    );
    Ok(())
}

fn parquet_scan(schema: &SchemaRef) -> Arc<dyn ExecutionPlan> {
    let config = FileScanConfigBuilder::new(
        ObjectStoreUrl::parse("test:///").unwrap(),
        Arc::new(ParquetSource::new(Arc::clone(schema))),
    )
    .with_file(PartitionedFile::new("x".to_string(), 100))
    .build();
    DataSourceExec::from_data_source(config)
}

fn limit_split_scan() -> Result<(SchemaRef, Arc<dyn ExecutionPlan>)> {
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(
            "s",
            DataType::Struct(vec![Field::new("value", DataType::Int64, true)].into()),
            true,
        ),
    ]));
    Ok((Arc::clone(&schema), parquet_scan(&schema)))
}

fn limit_split_exprs(schema: &SchemaRef) -> Result<Vec<ProjectionExpr>> {
    let leaf: Arc<dyn PhysicalExpr> = Arc::new(ScalarFunctionExpr::new(
        "get_field",
        datafusion_functions::core::get_field(),
        vec![
            col("s", schema)?,
            Arc::new(Literal::new(ScalarValue::from("value"))),
        ],
        Arc::new(Field::new("v", DataType::Int64, true)),
        Arc::new(ConfigOptions::default()),
    ));
    Ok(vec![
        ProjectionExpr {
            expr: leaf,
            alias: "v".to_string(),
        },
        ProjectionExpr {
            expr: binary(
                col("id", schema)?,
                Operator::Plus,
                Arc::new(Literal::new(ScalarValue::Int64(Some(1)))),
                schema,
            )?,
            alias: "w".to_string(),
        },
    ])
}

/// A real five-row Parquet file and the scan the planner builds over it, so a
/// hand-built chain above it can be *run*, not only formatted.
async fn five_row_parquet(
    dir: &tempfile::TempDir,
) -> Result<(SessionContext, Arc<dyn ExecutionPlan>)> {
    let path = dir.path().join("leaf_split_rows.parquet");
    let path = path.to_str().expect("temp path is not utf-8");
    let ctx = SessionContext::new();
    ctx.sql(&format!(
        "COPY (SELECT column1 AS id, column2 AS s FROM VALUES \
           (1, {{value: 100}}), (2, {{value: 200}}), (3, {{value: 150}}), \
           (4, {{value: 300}}), (5, {{value: 250}})) \
         TO '{path}' STORED AS PARQUET"
    ))
    .await?
    .collect()
    .await?;
    ctx.register_parquet("t", path, ParquetReadOptions::default())
        .await?;
    let scan = ctx.table("t").await?.create_physical_plan().await?;
    Ok((ctx, scan))
}

/// The marker from #27494: `invoke_with_args` is an `exec_err!`, so it returns
/// rows only if the split put it inside the scan.
fn marker_exprs() -> Vec<ProjectionExpr> {
    vec![ProjectionExpr {
        expr: Arc::new(ScalarFunctionExpr::new(
            "file_row_index",
            datafusion_functions::core::file_row_index(),
            vec![],
            Arc::new(Field::new("r", DataType::Int64, true)),
            Arc::new(ConfigOptions::default()),
        )),
        alias: "r".to_string(),
    }]
}

/// Each node in the chain keeps its own `skip` and `fetch` across the rebuild.
/// Losing one returns the wrong rows, with no sign of it in the plan.
///
/// Neither shape is reachable from SQL: an `OFFSET` with no `LIMIT` is absorbed
/// by the scan before any limit exists, and the fetch on a
/// `CoalescePartitionsExec` is put there by `LimitPushdown`, which runs after
/// this rule's first pass.
#[tokio::test]
async fn split_keeps_each_chain_node_fetch() -> Result<()> {
    // Neither snapshot can see the failure the issue reports: they do not run
    // the plan, and a `get_field` leaf returns the same rows whether or not it
    // reaches the scan. The same chain with the marker leaf does run, and sees
    // both halves — without the split the marker errors, and a dropped `skip`
    // comes back as the wrong rows.
    let dir = tempfile::tempdir()?;
    let (ctx, scan) = five_row_parquet(&dir).await?;
    let limit: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(scan, 2, None));
    let projection: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(marker_exprs(), limit)?);
    let optimized =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::default())?;
    assert_batches_eq!(
        [
            "+---+", "| r |", "+---+", "| 2 |", "| 3 |", "| 4 |", "+---+"
        ],
        &collect(optimized, ctx.task_ctx()).await?
    );

    let (schema, scan) = limit_split_scan()?;
    let limit: Arc<dyn ExecutionPlan> = Arc::new(GlobalLimitExec::new(scan, 2, None));
    let projection: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(limit_split_exprs(&schema)?, limit)?);

    assert_snapshot!(
        OptimizationTest::new(projection, ProjectionPushdown::new(), false),
        @r"
    OptimizationTest:
      input:
        - ProjectionExec: expr=[get_field(s@1, value) as v, id@0 + 1 as w]
        -   GlobalLimitExec: skip=2, fetch=None
        -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, s], file_type=parquet
      output:
        Ok:
          - ProjectionExec: expr=[__datafusion_leaf_0@1 as v, id@0 + 1 as w]
          -   GlobalLimitExec: skip=2, fetch=None
          -     DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, get_field(s@1, value) as __datafusion_leaf_0], file_type=parquet
    "
    );

    let (schema, scan) = limit_split_scan()?;
    let coalesce: Arc<dyn ExecutionPlan> =
        Arc::new(CoalescePartitionsExec::new(scan).with_fetch(Some(4)));
    let limit: Arc<dyn ExecutionPlan> =
        Arc::new(GlobalLimitExec::new(coalesce, 1, Some(3)));
    let projection: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(limit_split_exprs(&schema)?, limit)?);

    assert_snapshot!(
        OptimizationTest::new(projection, ProjectionPushdown::new(), false),
        @r"
    OptimizationTest:
      input:
        - ProjectionExec: expr=[get_field(s@1, value) as v, id@0 + 1 as w]
        -   GlobalLimitExec: skip=1, fetch=3
        -     CoalescePartitionsExec: fetch=4
        -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, s], file_type=parquet
      output:
        Ok:
          - ProjectionExec: expr=[__datafusion_leaf_0@1 as v, id@0 + 1 as w]
          -   GlobalLimitExec: skip=1, fetch=3
          -     CoalescePartitionsExec: fetch=4
          -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, get_field(s@1, value) as __datafusion_leaf_0], file_type=parquet
    "
    );
    Ok(())
}

/// A `BufferExec` is not a chain node, but as the *bottom* of the chain it
/// delegates the swap to its own input, so the leaf still reaches the scan in
/// one pass. Both of its inserters run after this rule's first pass —
/// `HashJoinBuffering` before the second, `PushdownSort` after it — and no
/// query in the suite leaves a leaf above one.
#[tokio::test]
async fn leaf_reaches_the_scan_below_a_pass_through_node() -> Result<()> {
    // The snapshot stops at the plan. Running the same chain over a real source
    // is what shows the marker reached the scan rather than the limit.
    let dir = tempfile::tempdir()?;
    let (ctx, scan) = five_row_parquet(&dir).await?;
    let buffer: Arc<dyn ExecutionPlan> = Arc::new(BufferExec::new(scan, 4));
    let limit: Arc<dyn ExecutionPlan> =
        Arc::new(GlobalLimitExec::new(buffer, 1, Some(3)));
    let projection: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(marker_exprs(), limit)?);
    let optimized =
        ProjectionPushdown::new().optimize(projection, &ConfigOptions::default())?;
    assert_batches_eq!(
        [
            "+---+", "| r |", "+---+", "| 1 |", "| 2 |", "| 3 |", "+---+"
        ],
        &collect(optimized, ctx.task_ctx()).await?
    );

    let (schema, scan) = limit_split_scan()?;
    let buffer: Arc<dyn ExecutionPlan> = Arc::new(BufferExec::new(scan, 4));
    let limit: Arc<dyn ExecutionPlan> =
        Arc::new(GlobalLimitExec::new(buffer, 1, Some(3)));
    let projection: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(limit_split_exprs(&schema)?, limit)?);

    assert_snapshot!(
        OptimizationTest::new(projection, ProjectionPushdown::new(), false),
        @r"
    OptimizationTest:
      input:
        - ProjectionExec: expr=[get_field(s@1, value) as v, id@0 + 1 as w]
        -   GlobalLimitExec: skip=1, fetch=3
        -     BufferExec: capacity=4
        -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, s], file_type=parquet
      output:
        Ok:
          - ProjectionExec: expr=[__datafusion_leaf_0@1 as v, id@0 + 1 as w]
          -   GlobalLimitExec: skip=1, fetch=3
          -     BufferExec: capacity=4
          -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, get_field(s@1, value) as __datafusion_leaf_0], file_type=parquet
    "
    );
    Ok(())
}

/// A `FilterExec` at the bottom of the chain takes the lower projection by
/// holding it over its own input, so the leaf reaches the scan only on this
/// rule's second run. Plain SQL does not reach this: the logical optimizer
/// extracts the leaf first, leaving none on the filter. The shape needs
/// `get_field`'s narrowing, and a `get_field` leaf returns the same rows either
/// way, so unlike the two tests above this one can only pin the plan.
#[tokio::test]
async fn leaf_reaches_the_scan_below_a_filter() -> Result<()> {
    // Three columns so the lower projection narrows; with two it does not, and
    // `FilterExec` declines before reaching the branch this test is about.
    let schema: SchemaRef = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, true),
        Field::new(
            "s",
            DataType::Struct(vec![Field::new("value", DataType::Int64, true)].into()),
            true,
        ),
        Field::new("k", DataType::Int64, true),
    ]));
    let predicate = binary(
        col("id", &schema)?,
        Operator::Gt,
        Arc::new(Literal::new(ScalarValue::Int64(Some(0)))),
        &schema,
    )?;
    let filter: Arc<dyn ExecutionPlan> =
        Arc::new(FilterExec::try_new(predicate, parquet_scan(&schema))?);
    let limit: Arc<dyn ExecutionPlan> =
        Arc::new(GlobalLimitExec::new(filter, 1, Some(3)));
    let projection: Arc<dyn ExecutionPlan> =
        Arc::new(ProjectionExec::try_new(limit_split_exprs(&schema)?, limit)?);

    let first = ProjectionPushdown::new()
        .optimize(Arc::clone(&projection), &ConfigOptions::default())?;
    assert_snapshot!(
        OptimizationTest::new(projection, ProjectionPushdown::new(), false),
        @r"
    OptimizationTest:
      input:
        - ProjectionExec: expr=[get_field(s@1, value) as v, id@0 + 1 as w]
        -   GlobalLimitExec: skip=1, fetch=3
        -     FilterExec: id@0 > 0
        -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, s, k], file_type=parquet
      output:
        Ok:
          - ProjectionExec: expr=[__datafusion_leaf_0@1 as v, id@0 + 1 as w]
          -   GlobalLimitExec: skip=1, fetch=3
          -     FilterExec: id@0 > 0
          -       ProjectionExec: expr=[id@0 as id, get_field(s@1, value) as __datafusion_leaf_0]
          -         DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, s, k], file_type=parquet
    "
    );

    assert_snapshot!(
        OptimizationTest::new(first, ProjectionPushdown::new(), false),
        @r"
    OptimizationTest:
      input:
        - ProjectionExec: expr=[__datafusion_leaf_0@1 as v, id@0 + 1 as w]
        -   GlobalLimitExec: skip=1, fetch=3
        -     FilterExec: id@0 > 0
        -       ProjectionExec: expr=[id@0 as id, get_field(s@1, value) as __datafusion_leaf_0]
        -         DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, s, k], file_type=parquet
      output:
        Ok:
          - ProjectionExec: expr=[__datafusion_leaf_0@1 as v, id@0 + 1 as w]
          -   GlobalLimitExec: skip=1, fetch=3
          -     FilterExec: id@0 > 0
          -       DataSourceExec: file_groups={1 group: [[x]]}, projection=[id, get_field(s@1, value) as __datafusion_leaf_0], file_type=parquet
    "
    );
    Ok(())
}
