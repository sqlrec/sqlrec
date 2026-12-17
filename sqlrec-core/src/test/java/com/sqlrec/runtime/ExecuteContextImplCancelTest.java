package com.sqlrec.runtime;

import org.apache.calcite.jdbc.CalciteSchema;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class ExecuteContextImplCancelTest {

    @Test
    public void testCancelMarksSelfAndAllDescendants() {
        ExecuteContextImpl root = new ExecuteContextImpl(CalciteSchema.createRootSchema(false));
        ExecuteContextImpl child = root.child();
        ExecuteContextImpl grandChild = child.child();

        assertFalse(root.isCancelled());
        assertFalse(child.isCancelled());
        assertFalse(grandChild.isCancelled());

        root.cancel();

        assertTrue(root.isCancelled());
        assertTrue(child.isCancelled());
        assertTrue(grandChild.isCancelled());
    }

    @Test
    public void testCancelChildDoesNotAffectAncestorOrSibling() {
        ExecuteContextImpl root = new ExecuteContextImpl(CalciteSchema.createRootSchema(false));
        ExecuteContextImpl childA = root.child();
        ExecuteContextImpl childB = root.child();
        ExecuteContextImpl grandChildOfA = childA.child();

        childA.cancel();

        assertTrue(childA.isCancelled());
        assertTrue(grandChildOfA.isCancelled());
        assertFalse(root.isCancelled());
        assertFalse(childB.isCancelled());
    }

    @Test
    public void childCreatedAfterCancellationSeesCancelled() {
        ExecuteContextImpl root = new ExecuteContextImpl(CalciteSchema.createRootSchema(false));
        root.cancel();
        ExecuteContextImpl child = root.child();
        assertTrue(child.isCancelled());
    }

    @Test
    public void testCancelIsIdempotent() {
        ExecuteContextImpl root = new ExecuteContextImpl(CalciteSchema.createRootSchema(false));
        root.cancel();
        root.cancel();
        assertTrue(root.isCancelled());
    }

    @Test
    public void testDeepChainCancelled() {
        ExecuteContextImpl root = new ExecuteContextImpl(CalciteSchema.createRootSchema(false));
        ExecuteContextImpl c1 = root.child();
        ExecuteContextImpl c2 = c1.child();
        ExecuteContextImpl c3 = c2.child();
        ExecuteContextImpl c4 = c3.child();
        ExecuteContextImpl siblingOfC2 = c1.child();

        root.cancel();
        assertTrue(c4.isCancelled());

        root = new ExecuteContextImpl(CalciteSchema.createRootSchema(false));
        c1 = root.child();
        c2 = c1.child();
        siblingOfC2 = c1.child();
        c1.cancel();
        assertTrue(c2.isCancelled());
        assertTrue(siblingOfC2.isCancelled());
    }

    @Test
    public void nestedCallsShareVariablesButKeepIndependentPaths() {
        var root = new ExecuteContextImpl(CalciteSchema.createRootSchema(false)).enterFunction("fun1");
        root.setVariable("k", "v");
        var child = root.child().enterFunction("fun2");
        child.setVariable("k2", "v2");

        assertEquals("v", child.getVariable("k"));
        assertEquals("v2", root.getVariable("k2"));
        assertThrows(RuntimeException.class, () -> child.enterFunction("fun1"));
        assertThrows(RuntimeException.class, () -> child.childWithIsolatedReturn().enterFunction("fun2"));
        root.enterFunction("fun2");
    }
}
