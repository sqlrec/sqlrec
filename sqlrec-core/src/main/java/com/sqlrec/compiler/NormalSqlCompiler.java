package com.sqlrec.compiler;

import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.rules.RuleManager;
import com.sqlrec.runtime.CalciteBindable;
import com.sqlrec.schema.RootFirstCatalogReader;
import org.apache.calcite.adapter.enumerable.EnumerableConvention;
import org.apache.calcite.adapter.enumerable.EnumerableCalc;
import org.apache.calcite.adapter.enumerable.EnumerableInterpretable;
import org.apache.calcite.adapter.enumerable.EnumerableRel;
import org.apache.calcite.adapter.enumerable.EnumerableRelImplementor;
import org.apache.calcite.config.Lex;
import org.apache.calcite.config.NullCollation;
import org.apache.calcite.jdbc.CalciteSchema;
import org.apache.calcite.jdbc.JavaTypeFactoryImpl;
import org.apache.calcite.linq4j.tree.ClassDeclaration;
import org.apache.calcite.linq4j.tree.Expressions;
import org.apache.calcite.plan.RelOptCluster;
import org.apache.calcite.plan.RelOptLattice;
import org.apache.calcite.plan.RelOptMaterialization;
import org.apache.calcite.plan.RelOptPlanner;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.RelTraitSet;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.prepare.CalciteCatalogReader;
import org.apache.calcite.rel.RelNode;
import org.apache.calcite.rel.RelRoot;
import org.apache.calcite.rel.metadata.DefaultRelMetadataProvider;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rel.type.RelDataTypeSystem;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.runtime.Bindable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeFactoryImpl;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.util.SqlOperatorTables;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorUtil;
import org.apache.calcite.sql2rel.SqlToRelConverter;
import org.apache.calcite.sql2rel.StandardConvertletTable;
import org.apache.calcite.tools.Program;
import org.apache.calcite.tools.Programs;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.apache.calcite.linq4j.Nullness.castNonNull;
import static org.apache.calcite.prepare.Prepare.THREAD_EXPAND;
import static org.apache.calcite.prepare.Prepare.THREAD_INSUBQUERY_THRESHOLD;

public class NormalSqlCompiler {
    private static final Logger log = LoggerFactory.getLogger(NormalSqlCompiler.class);

    public static CalciteBindable getNormalSqlBindable(String sql, CalciteSchema schema, String defaultSchema) throws Exception {
        log.info("compile sql: {}", sql);
        SqlParser.Config parserConfig = SqlParser.configBuilder()
                .setLex(Lex.MYSQL)
                .setConformance(SqlConformanceEnum.DEFAULT)
                .build();

        // Parse the SQL query
        SqlParser parser = SqlParser.create(sql, parserConfig);
        SqlNode sqlNode = parser.parseQuery();
        applyWindowNullOrdering(sqlNode);

        // Validate the SQL query
        CalciteCatalogReader catalogReader = getCatalogReader(schema, defaultSchema);
        SqlValidator validator = createSqlValidator(catalogReader);
        SqlNode validatedSqlNode = validator.validate(sqlNode);
        if (!SqlKind.DML.contains(validatedSqlNode.getKind())) {
            validator.getValidatedNodeType(validatedSqlNode).getFieldList()
                    .forEach(field -> DataTypeUtils.requireSupportedColumnType(field.getType()));
        }

        boolean containKvTable = SqlTypeChecker.isSqlContainKvTable(validatedSqlNode, schema, defaultSchema);

        // Convert the SQL query to a relational expression
        VolcanoPlanner planner = RuleManager.createPlanner(containKvTable);
        SqlToRelConverter converter = createSqlToRelConverter(validator, catalogReader, planner);
        RelRoot root = converter.convertQuery(validatedSqlNode, false, true);
        String logicalPlan = RelOptUtil.toString(root.rel);
        log.info("compile rel: {}", logicalPlan);

        // todo use Programs.standard() when don't access outside storage
        Program program = getProgram();
        RelTraitSet desiredTraits = getDesiredRootTraitSet(root);
        RelNode bestExp = program.run(planner, root.rel, desiredTraits, new ArrayList<>(), new ArrayList<>());
        List<String> outputNames = SqlKind.DML.contains(root.kind)
                ? bestExp.getRowType().getFieldNames()
                : SqlValidatorUtil.uniquify(root.validatedRowType.getFieldNames(),
                        catalogReader.nameMatcher().isCaseSensitive());
        bestExp = restoreVisibleProjection(root, bestExp, outputNames);
        RelDataType outputType = bestExp.getRowType();
        if (!outputType.getFieldNames().equals(outputNames)) {
            // An identity projection can be optimized away even when it renames columns.
            outputType = bestExp.getCluster().getTypeFactory()
                    .createStructType(RelOptUtil.getFieldTypeList(outputType), outputNames);
        }
        String physicalPlan = RelOptUtil.toString(bestExp);
        log.info("compile bestExp: {}", physicalPlan);

        String javaExpression = getJavaExpression((EnumerableRel) bestExp, EnumerableRel.Prefer.ARRAY);
        log.info("compile javaExpression: {}", javaExpression);

        Map<String, Object> parameters = new HashMap<>();
        @SuppressWarnings("unchecked")
        Bindable<Object[]> bindable = EnumerableInterpretable.toBindable(
                parameters,
                null,
                (EnumerableRel) bestExp,
                EnumerableRel.Prefer.ARRAY
        );

        return new CalciteBindable(parameters, bindable, bestExp, outputType.getFieldList(),
                sqlNode, logicalPlan, physicalPlan, javaExpression);
    }

    private static void applyWindowNullOrdering(SqlNode sqlNode) {
        sqlNode.accept(new SqlBasicVisitor<Void>() {
            @Override
            public Void visit(SqlCall call) {
                if (call instanceof SqlWindow window) {
                    // Calcite does not apply the validator's default null collation to window sorts.
                    SqlNodeList orderBy = window.getOrderList();
                    for (int i = 0; i < orderBy.size(); i++) {
                        SqlNode sortKey = orderBy.get(i);
                        if (sortKey.getKind() != SqlKind.NULLS_FIRST && sortKey.getKind() != SqlKind.NULLS_LAST) {
                            orderBy.set(i, SqlStdOperatorTable.NULLS_LAST.createCall(sortKey.getParserPosition(), sortKey));
                        }
                    }
                }
                return super.visit(call);
            }
        });
    }

    private static SqlToRelConverter createSqlToRelConverter(
            SqlValidator validator, CalciteCatalogReader catalogReader, VolcanoPlanner planner) {
        RelOptCluster cluster = RelOptCluster.create(planner, new RexBuilder(new JavaTypeFactoryImpl()));
        SqlToRelConverter.Config config = SqlToRelConverter.config()
                .withTrimUnusedFields(true)
                .withExpand(THREAD_EXPAND.get())
                .withInSubQueryThreshold(castNonNull(THREAD_INSUBQUERY_THRESHOLD.get()))
                .withExplain(false);
        return new SqlToRelConverter(
                (rowType, queryString, schemaPath, viewPath) -> {
                    throw new UnsupportedOperationException("cannot expand view");
                },
                validator,
                catalogReader,
                cluster,
                StandardConvertletTable.INSTANCE,
                config
        );
    }

    private static RelNode restoreVisibleProjection(
            RelRoot root, RelNode optimized, List<String> outputNames) {
        if (root.isRefTrivial()) {
            return optimized;
        }
        // Calcite may append hidden ORDER BY fields. Keep them for sorting, then
        // project only the SELECT fields, with their validated names and types.
        RexBuilder rexBuilder = root.rel.getCluster().getRexBuilder();
        List<RexNode> projects = new ArrayList<>();
        for (var field : root.fields) {
            projects.add(rexBuilder.makeInputRef(optimized, field.left));
        }
        return EnumerableCalc.create(optimized, RexProgram.create(
                optimized.getRowType(), projects, null, outputNames, rexBuilder));
    }

    public static Program getProgram() {
        final Program program1 =
                (planner, rel, requiredOutputTraits, materializations, lattices) -> {
                    for (RelOptMaterialization materialization : materializations) {
                        planner.addMaterialization(materialization);
                    }
                    for (RelOptLattice lattice : lattices) {
                        planner.addLattice(lattice);
                    }

                    planner.setRoot(rel);
                    final RelNode rootRel2 =
                            rel.getTraitSet().equals(requiredOutputTraits)
                                    ? rel
                                    : planner.changeTraits(rel, requiredOutputTraits);
                    if (rootRel2 == null) {
                        throw new IllegalStateException("Planner could not apply required root traits");
                    }

                    planner.setRoot(rootRel2);
                    final RelOptPlanner planner2 = planner.chooseDelegate();
                    final RelNode rootRel3 = planner2.findBestExp();
                    if (rootRel3 == null) {
                        throw new IllegalStateException("Planner could not implement relational expression");
                    }
                    return rootRel3;
                };

        return Programs.sequence(Programs.subQuery(DefaultRelMetadataProvider.INSTANCE),
                program1,
                Programs.calc(DefaultRelMetadataProvider.INSTANCE));
    }

    public static CalciteCatalogReader getCatalogReader(CalciteSchema schema, String defaultSchema) {
        return new RootFirstCatalogReader(
                schema,
                Collections.singletonList(defaultSchema),
                new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT),
                null);
    }

    public static SqlValidator createSqlValidate(CalciteSchema schema, String defaultSchema) {
        return createSqlValidator(getCatalogReader(schema, defaultSchema));
    }

    private static SqlValidator createSqlValidator(CalciteCatalogReader catalogReader) {
        return SqlValidatorUtil.newValidator(
                getOperatorTable(catalogReader),
                catalogReader,
                new SqlTypeFactoryImpl(RelDataTypeSystem.DEFAULT),
                SqlValidator.Config.DEFAULT.withDefaultNullCollation(NullCollation.LAST)
        );
    }

    public static SqlOperatorTable getOperatorTable(CalciteCatalogReader catalogReader) {
        final List<SqlOperatorTable> list = new ArrayList<>();
        list.add(SqlStdOperatorTable.instance());
        list.add(catalogReader);
        return SqlOperatorTables.chain(list);
    }

    private static RelTraitSet getDesiredRootTraitSet(RelRoot root) {
        // Make sure non-CallingConvention traits, if any, are preserved
        return root.rel.getTraitSet()
                .replace(EnumerableConvention.INSTANCE)
                .replace(root.collation)
                .simplify();
    }

    public static String getJavaExpression(EnumerableRel rel, EnumerableRel.Prefer prefer) {
        EnumerableRelImplementor relImplementor =
                new EnumerableRelImplementor(rel.getCluster().getRexBuilder(), new HashMap<>());
        final ClassDeclaration expr = relImplementor.implementRoot(rel, prefer);
        return Expressions.toString(expr.memberDeclarations, "\n", false);
    }
}
