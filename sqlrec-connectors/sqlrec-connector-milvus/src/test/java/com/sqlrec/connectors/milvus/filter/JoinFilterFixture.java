package com.sqlrec.connectors.milvus.filter;

import com.sqlrec.common.schema.BoundFilter;
import org.apache.calcite.rex.RexDynamicParam;
import org.apache.calcite.rex.RexInputRef;
import org.apache.calcite.rex.RexNode;
import org.apache.calcite.rex.RexShuttle;

import java.util.List;

/** Adapt existing join-layout fixtures to connector-local fields and parameter slots. */
final class JoinFilterFixture {
    private JoinFilterFixture() {}

    static String render(RexNode node, Object[] values, List<String> fields) {
        Object[] params = values == null ? new Object[0] : values;
        return MilvusFilterBuilder.buildJoinFilter(new BoundFilter(template(node, params.length), params), fields);
    }

    static boolean supports(RexNode node, int leftSize, int rightSize) {
        return MilvusFilterBuilder.supportsFilter(template(node, leftSize), rightSize);
    }

    private static RexNode template(RexNode node, int leftSize) {
        if (node == null) return null;
        return node.accept(new RexShuttle() {
            @Override public RexNode visitInputRef(RexInputRef ref) {
                int index = ref.getIndex();
                return index < leftSize ? new RexDynamicParam(ref.getType(), index)
                        : new RexInputRef(index - leftSize, ref.getType());
            }
        });
    }
}
