package com.sqlrec.rules;

import org.apache.calcite.adapter.enumerable.EnumerableRules;
import org.apache.calcite.config.CalciteSystemProperty;
import org.apache.calcite.interpreter.Bindables;
import org.apache.calcite.plan.ConventionTraitDef;
import org.apache.calcite.plan.RelOptUtil;
import org.apache.calcite.plan.volcano.VolcanoPlanner;
import org.apache.calcite.rel.RelCollationTraitDef;
import org.apache.calcite.rel.rules.CoreRules;
import org.apache.calcite.rel.rules.JoinPushThroughJoinRule;

public class RuleManager {
    public static final SqlRecFilterTableScanRule FILTER_SCAN =
            SqlRecFilterTableScanRule.create();
    public static final SqlRecFilterTableScanRule FILTER_INTERPRETER_SCAN =
            SqlRecFilterTableScanRule.createInterpreter();
    public static final SqlRecFilterIntoJoinRule FILTER_INTO_JOIN =
            new SqlRecFilterIntoJoinRule();
    public static final SqlRecKvJoinRule KV_JOIN =
            SqlRecKvJoinRule.DEFAULT_CONFIG.toRule(SqlRecKvJoinRule.class);
    public static final SqlRecVectorJoinRule VECTOR_JOIN_WITH_FILTER =
            new SqlRecVectorJoinRule(true);
    public static final SqlRecVectorJoinRule VECTOR_JOIN_NO_FILTER =
            new SqlRecVectorJoinRule(false);
    public static final SqlRecTableModifyRule SQLREC_TABLE_MODIFY =
            SqlRecTableModifyRule.DEFAULT_CONFIG.toRule(SqlRecTableModifyRule.class);
    public static final SqlRecUnionRule SQLREC_UNION =
            SqlRecUnionRule.DEFAULT_CONFIG.toRule(SqlRecUnionRule.class);

    public static VolcanoPlanner createPlanner(boolean addKvTableRules) {
        VolcanoPlanner planner = new VolcanoPlanner();
        planner.addRelTraitDef(ConventionTraitDef.INSTANCE);
        if (CalciteSystemProperty.ENABLE_COLLATION_TRAIT.value()) {
            planner.addRelTraitDef(RelCollationTraitDef.INSTANCE);
        }
        RelOptUtil.registerDefaultRules(planner, false, true);

        planner.removeRule(EnumerableRules.TO_INTERPRETER);

        if (addKvTableRules) {
            addKvTableRules(planner);
        }

        planner.removeRule(EnumerableRules.ENUMERABLE_TABLE_MODIFICATION_RULE);
        planner.addRule(SQLREC_TABLE_MODIFY);

        planner.removeRule(EnumerableRules.ENUMERABLE_UNION_RULE);
        planner.addRule(SQLREC_UNION);

        return planner;
    }

    private static void addKvTableRules(VolcanoPlanner planner) {
        planner.removeRule(CoreRules.FILTER_SCAN);
        planner.addRule(FILTER_SCAN);

        planner.removeRule(CoreRules.FILTER_INTERPRETER_SCAN);
        planner.addRule(FILTER_INTERPRETER_SCAN);

        planner.removeRule(CoreRules.FILTER_INTO_JOIN);
        planner.addRule(FILTER_INTO_JOIN);

        // Keep general join conversion disabled for the whole statement in KV mode.
        // Single-key equalities are handled by KV_JOIN, including its nested-loop fallback.
        // Vector lookups use their own rules to preserve per-input Top-K.
        planner.removeRule(Bindables.BINDABLE_JOIN_RULE);
        planner.removeRule(EnumerableRules.ENUMERABLE_JOIN_RULE);
        planner.removeRule(EnumerableRules.ENUMERABLE_MERGE_JOIN_RULE);
        planner.addRule(KV_JOIN);
        planner.addRule(VECTOR_JOIN_WITH_FILTER);
        planner.addRule(VECTOR_JOIN_NO_FILTER);
        planner.addRule(new SqlRecTextJoinRule(true));
        planner.addRule(new SqlRecTextJoinRule(false));

        planner.removeRule(CoreRules.JOIN_PUSH_EXPRESSIONS);
        planner.removeRule(CoreRules.JOIN_COMMUTE);
        // This rewrite can move a KV lookup table ahead of the input supplying its key.
        planner.removeRule(JoinPushThroughJoinRule.LEFT);
    }
}
