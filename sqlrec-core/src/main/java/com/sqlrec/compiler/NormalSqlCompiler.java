package com.sqlrec.compiler;

import com.sqlrec.common.utils.DataTypeUtils;
import com.sqlrec.rules.RuleManager;
import com.sqlrec.runtime.CalciteBindable;
import com.sqlrec.schema.RootFirstCatalogReader;
import com.sqlrec.sql.parser.SqlUnparseUtils;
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
import org.apache.calcite.rel.core.SetOp;
import org.apache.calcite.rel.metadata.DefaultRelMetadataProvider;
import org.apache.calcite.rel.type.RelDataType;
import org.apache.calcite.rex.RexBuilder;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexProgram;
import org.apache.calcite.runtime.Bindable;
import org.apache.calcite.sql.SqlCall;
import org.apache.calcite.sql.SqlCharStringLiteral;
import org.apache.calcite.sql.SqlKind;
import org.apache.calcite.sql.SqlNode;
import org.apache.calcite.sql.SqlNodeList;
import org.apache.calcite.sql.SqlOperatorTable;
import org.apache.calcite.sql.SqlWindow;
import org.apache.calcite.sql.fun.SqlStdOperatorTable;
import org.apache.calcite.sql.parser.SqlParseException;
import org.apache.calcite.sql.parser.SqlParser;
import org.apache.calcite.sql.type.SqlTypeName;
import org.apache.calcite.sql.util.SqlBasicVisitor;
import org.apache.calcite.sql.util.SqlOperatorTables;
import org.apache.calcite.sql.validate.SqlConformanceEnum;
import org.apache.calcite.sql.validate.SqlValidator;
import org.apache.calcite.sql.validate.SqlValidatorImpl;
import org.apache.calcite.sql.validate.SqlValidatorScope;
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

    static CalciteBindable compile(SqlNode node, CalciteSchema schema, String defaultSchema) throws Exception {
        return getNormalSqlBindable(SqlUnparseUtils.format(node), schema, defaultSchema);
    }

    public static CalciteBindable getNormalSqlBindable(
            String sql, CalciteSchema schema, String defaultSchema) throws Exception {
        log.info("compile sql: {}", sql);
        SqlNode parsed = parseSql(sql);
        var catalog = getCatalogReader(schema, defaultSchema);
        var validator = createSqlValidator(catalog);
        SqlNode validated = validateSql(parsed, validator);

        boolean hasKvTable = SqlTypeChecker.containsKvTable(validated, schema, defaultSchema);
        var planner = RuleManager.createPlanner(hasKvTable);
        RelRoot root = buildLogicalPlan(validated, validator, catalog, planner);
        String logicalPlan = RelOptUtil.toString(root.rel);
        log.info("compile rel: {}", logicalPlan);

        RelNode optimized = optimize(root, planner);
        List<String> outputNames = resolveOutputNames(root, optimized, catalog);
        var plan = (EnumerableRel) restoreVisibleProjection(root, optimized, outputNames);
        return createBindable(plan, resolveOutputType(plan, outputNames), logicalPlan);
    }

    private static SqlNode parseSql(String sql) throws SqlParseException {
        SqlParser.Config config = SqlParser.configBuilder()
                .setLex(Lex.MYSQL)
                .setConformance(SqlConformanceEnum.DEFAULT)
                .build();
        SqlNode parsed = SqlParser.create(sql, config).parseQuery();
        applyWindowNullOrdering(parsed);
        return parsed;
    }

    private static SqlNode validateSql(SqlNode parsed, SqlValidator validator) {
        SqlNode validated = validator.validate(parsed);
        if (!SqlKind.DML.contains(validated.getKind())) {
            validator.getValidatedNodeType(validated).getFieldList()
                    .forEach(field -> DataTypeUtils.requireSupportedColumnType(field.getType()));
        }
        return validated;
    }

    private static RelRoot buildLogicalPlan(SqlNode validated, SqlValidator validator,
            CalciteCatalogReader catalog, VolcanoPlanner planner) {
        RelOptCluster cluster = RelOptCluster.create(planner, new RexBuilder(catalog.getTypeFactory()));
        SqlToRelConverter.Config config = SqlToRelConverter.config()
                .withTrimUnusedFields(true)
                .withExpand(THREAD_EXPAND.get())
                .withInSubQueryThreshold(castNonNull(THREAD_INSUBQUERY_THRESHOLD.get()))
                .withExplain(false);
        var converter = new SqlToRelConverter(
                (rowType, queryString, schemaPath, viewPath) -> {
                    throw new UnsupportedOperationException("cannot expand view");
                },
                validator,
                catalog,
                cluster,
                StandardConvertletTable.INSTANCE,
                config
        ) {
            @Override
            protected RexNode convertExtendedExpression(SqlNode node, Blackboard bb) {
                // Calcite uses the source width to decide whether an explicit CHAR cast needs padding.
                if (node instanceof SqlCall call && call.getKind() == SqlKind.CAST
                        && call.operand(0) instanceof SqlCharStringLiteral literal) {
                    RelDataType target = bb.getValidator().getValidatedNodeTypeIfKnown(call);
                    if (target != null && target.getSqlTypeName() == SqlTypeName.CHAR) {
                        return rexBuilder.makeCast(target, bb.convertLiteral(literal));
                    }
                }
                // Calcite otherwise rebuilds bare string literals as CHAR(n) even after validation.
                if (node instanceof SqlCharStringLiteral literal) {
                    RelDataType type = bb.getValidator().getValidatedNodeTypeIfKnown(literal);
                    if (type != null) {
                        return rexBuilder.makeCast(type, bb.convertLiteral(literal));
                    }
                }
                return super.convertExtendedExpression(node, bb);
            }

            @Override
            protected RelNode convertSetOp(SqlCall call) {
                SetOp setOp = (SetOp) super.convertSetOp(call);
                // SqlrecEnumerableUnion converts values after adjacent UNIONs have been merged.
                if (call.getKind() == SqlKind.UNION || setOp.isHomogeneous(false)) {
                    return setOp;
                }

                RelDataType rowType = validator.getValidatedNodeType(call);
                List<RelNode> inputs = setOp.getInputs().stream()
                        .map(input -> RelOptUtil.createCastRel(input, rowType, false))
                        .toList();
                return setOp.copy(setOp.getTraitSet(), inputs);
            }
        };
        return converter.convertQuery(validated, false, true);
    }

    private static RelNode optimize(RelRoot root, VolcanoPlanner planner) {
        return getProgram().run(planner, root.rel, getDesiredRootTraitSet(root), new ArrayList<>(), new ArrayList<>());
    }

    private static List<String> resolveOutputNames(RelRoot root, RelNode optimized, CalciteCatalogReader catalog) {
        if (SqlKind.DML.contains(root.kind)) {
            return optimized.getRowType().getFieldNames();
        }
        return SqlValidatorUtil.uniquify(root.validatedRowType.getFieldNames(), catalog.nameMatcher().isCaseSensitive());
    }

    private static RelDataType resolveOutputType(RelNode plan, List<String> outputNames) {
        RelDataType rowType = plan.getRowType();
        if (rowType.getFieldNames().equals(outputNames)) {
            return rowType;
        }
        // Calcite can remove an identity projection even when it renames columns.
        return plan.getCluster().getTypeFactory().createStructType(RelOptUtil.getFieldTypeList(rowType), outputNames);
    }

    private static CalciteBindable createBindable(EnumerableRel plan, RelDataType outputType, String logicalPlan) {
        String physicalPlan = RelOptUtil.toString(plan);
        log.info("compile bestExp: {}", physicalPlan);
        String javaExpression = getJavaExpression(plan, EnumerableRel.Prefer.ARRAY);
        log.info("compile javaExpression: {}", javaExpression);

        Map<String, Object> parameters = new HashMap<>();
        @SuppressWarnings("unchecked")
        Bindable<Object[]> bindable = EnumerableInterpretable.toBindable(
                parameters, null, plan, EnumerableRel.Prefer.ARRAY);
        return new CalciteBindable(parameters, bindable, plan, outputType.getFieldList(),
                logicalPlan, physicalPlan, javaExpression);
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
        return Programs.sequence(
                Programs.subQuery(DefaultRelMetadataProvider.INSTANCE),
                NormalSqlCompiler::optimizeRoot,
                Programs.calc(DefaultRelMetadataProvider.INSTANCE));
    }

    private static RelNode optimizeRoot(RelOptPlanner planner, RelNode root, RelTraitSet requiredTraits,
            List<RelOptMaterialization> materializations, List<RelOptLattice> lattices) {
        materializations.forEach(planner::addMaterialization);
        lattices.forEach(planner::addLattice);

        planner.setRoot(root);
        RelNode converted = root.getTraitSet().equals(requiredTraits)
                ? root : planner.changeTraits(root, requiredTraits);
        if (converted == null) {
            throw new IllegalStateException("Planner could not apply required root traits");
        }

        planner.setRoot(converted);
        RelNode optimized = planner.chooseDelegate().findBestExp();
        if (optimized == null) {
            throw new IllegalStateException("Planner could not implement relational expression");
        }
        return optimized;
    }

    public static CalciteCatalogReader getCatalogReader(CalciteSchema schema, String defaultSchema) {
        return new RootFirstCatalogReader(
                schema,
                Collections.singletonList(defaultSchema),
                new JavaTypeFactoryImpl(),
                null);
    }

    public static SqlValidator createSqlValidate(CalciteSchema schema, String defaultSchema) {
        return createSqlValidator(getCatalogReader(schema, defaultSchema));
    }

    private static SqlValidator createSqlValidator(CalciteCatalogReader catalogReader) {
        return new SqlValidatorImpl(
                getOperatorTable(catalogReader),
                catalogReader,
                catalogReader.getTypeFactory(),
                SqlValidator.Config.DEFAULT.withDefaultNullCollation(NullCollation.LAST)
        ) {
            @Override
            public RelDataType deriveType(SqlValidatorScope scope, SqlNode node) {
                RelDataType type = super.deriveType(scope, node);
                // Bare literals follow SQLRec STRING semantics. Explicit casts keep their declared type.
                if (node instanceof SqlCharStringLiteral && type.getSqlTypeName() == SqlTypeName.CHAR) {
                    var varchar = typeFactory.createTypeWithCharsetAndCollation(
                            typeFactory.createSqlType(SqlTypeName.VARCHAR), type.getCharset(), type.getCollation());
                    type = typeFactory.createTypeWithNullability(varchar, type.isNullable());
                    setValidatedNodeType(node, type);
                }
                return type;
            }
        };
    }

    public static SqlOperatorTable getOperatorTable(CalciteCatalogReader catalogReader) {
        return SqlOperatorTables.chain(SqlStdOperatorTable.instance(), catalogReader);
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
