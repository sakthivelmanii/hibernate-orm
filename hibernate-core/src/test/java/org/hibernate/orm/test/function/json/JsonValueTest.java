package org.hibernate.orm.test.function.json;

import java.util.HashMap;
import java.util.List;

import org.hibernate.HibernateException;
import org.hibernate.JDBCException;
import org.hibernate.QueryException;
import org.hibernate.community.dialect.SingleStoreDialect;
import org.hibernate.dialect.CockroachDialect;
import org.hibernate.dialect.DB2Dialect;
import org.hibernate.dialect.H2Dialect;
import org.hibernate.dialect.SpannerDialect;
import org.hibernate.dialect.SpannerPostgreSQLDialect;
import org.hibernate.sql.exec.ExecutionException;

import org.hibernate.testing.orm.junit.DialectFeatureChecks;
import org.hibernate.testing.orm.junit.DomainModel;
import org.hibernate.testing.orm.junit.RequiresDialect;
import org.hibernate.testing.orm.junit.RequiresDialectFeature;
import org.hibernate.testing.orm.junit.SessionFactory;
import org.hibernate.testing.orm.junit.SessionFactoryScope;
import org.hibernate.testing.orm.junit.SkipForDialect;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import jakarta.persistence.Tuple;

import static org.hibernate.orm.test.function.json.JsonTestHelper.assertNoInjection;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * @author Christian Beikov
 */
@DomainModel(annotatedClasses = EntityWithJson.class)
@SessionFactory(useCollectingStatementObserver = true)
@RequiresDialectFeature( feature = DialectFeatureChecks.SupportsJsonValue.class)
public class JsonValueTest {

	@BeforeEach
	public void prepareData(SessionFactoryScope scope) {
		scope.inTransaction( em -> {
			EntityWithJson entity = new EntityWithJson();
			entity.setId( 1L );
			entity.getJson().put( "theInt", 1 );
			entity.getJson().put( "theFloat", 0.1 );
			entity.getJson().put( "theString", "abc" );
			entity.getJson().put( "theBoolean", true );
			entity.getJson().put( "theNull", null );
			entity.getJson().put( "theArray", new String[] { "a", "b", "c" } );
			entity.getJson().put( "theObject", new HashMap<>( entity.getJson() ) );
			em.persist(entity);
		} );
	}

	@AfterEach
	public void cleanup(SessionFactoryScope scope) {
		scope.getSessionFactory().getSchemaManager().truncate();
	}

	@Test
	public void testSimple(SessionFactoryScope scope) {
		scope.inSession( em -> {
			//tag::hql-json-value-example[]
			List<Tuple> results = em.createQuery( "select json_value(e.json, '$.theString') from EntityWithJson e", Tuple.class )
					.getResultList();
			//end::hql-json-value-example[]
			assertEquals( 1, results.size() );
		} );
	}

	@Test
	public void testPassing(SessionFactoryScope scope) {
		scope.inSession( em -> {
			//tag::hql-json-value-passing-example[]
			List<Tuple> results = em.createQuery( "select json_value(e.json, '$.theArray[$idx]' passing 1 as idx) from EntityWithJson e", Tuple.class )
					.getResultList();
			//end::hql-json-value-passing-example[]
			assertEquals( 1, results.size() );
		} );
	}

	@Test
	public void testReturning(SessionFactoryScope scope) {
		scope.inSession( em -> {
			//tag::hql-json-value-returning-example[]
			List<Tuple> results = em.createQuery( "select json_value(e.json, '$.theInt' returning Integer) from EntityWithJson e", Tuple.class )
					.getResultList();
			//end::hql-json-value-returning-example[]
			assertEquals( 1, results.size() );
		} );
	}

	@Test
	@RequiresDialectFeature(feature = DialectFeatureChecks.SupportsJsonFunctionErrorBehavior.class)
	public void testOnError(SessionFactoryScope scope) {
		scope.inSession( em -> {
			try {
				//tag::hql-json-value-on-error-example[]
				em.createQuery( "select json_value('invalidJson', '$.theInt' error on error) from EntityWithJson e")
						.getResultList();
				//end::hql-json-value-on-error-example[]
				fail("error clause should fail because of invalid json document");
			}
			catch ( HibernateException e ) {
				if ( !( e instanceof JDBCException ) && !( e instanceof ExecutionException ) ) {
					throw e;
				}
			}
		} );
	}

	@Test
	@RequiresDialectFeature(feature = DialectFeatureChecks.SupportsJsonFunctionErrorBehavior.class)
	public void testOnEmpty(SessionFactoryScope scope) {
		scope.inSession( em -> {
			try {
				//tag::hql-json-value-on-empty-example[]
				em.createQuery("select json_value(e.json, '$.nonExisting' error on empty error on error) from EntityWithJson e" )
						.getResultList();
				//end::hql-json-value-on-empty-example[]
				fail("empty clause should fail because of json path doesn't produce results");
			}
			catch ( HibernateException e ) {
				if ( !( e instanceof JDBCException ) && !( e instanceof ExecutionException ) ) {
					throw e;
				}
			}
		} );
	}

	@Test
	public void testPathInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_value(e.json, :path) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPassingInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_value(e.json, '$[$a]' passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "'--" )
					.getResultList();
		} );
	}

	@Test
	@RequiresDialectFeature(feature = DialectFeatureChecks.SupportsJsonFunctionErrorBehavior.class)
	public void testPassingInjectionError(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_value(e.json, '$[$a]' passing :val as a error on empty) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPathPassingInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_value(e.json, :path passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$'--" )
					.setParameter( "val", "'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPathBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_value(e.json, :path) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$\\'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPassingBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_value(e.json, '$[$a]' passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "\\'--" )
					.getResultList();
		} );
	}

	@Test
	@RequiresDialectFeature(feature = DialectFeatureChecks.SupportsJsonFunctionErrorBehavior.class)
	public void testPassingBackslashInjectionError(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_value(e.json, '$[$a]' passing :val as a error on empty) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "\\'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPathPassingBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_value(e.json, :path passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$\\'--" )
					.setParameter( "val", "\\'--" )
					.getResultList();
		} );
	}

	@Test
	@SkipForDialect(dialectClass = H2Dialect.class, reason = "The H2 emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = CockroachDialect.class, reason = "The CockroachDB emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SingleStoreDialect.class, reason = "The SingleStore emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = DB2Dialect.class, reason = "DB2 doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SpannerPostgreSQLDialect.class, reason = "The Spanner PostgreSQL emulation doesn't support quoted member names in JSON paths")
	public void testPathQuoteRoundTrip(SessionFactoryScope scope) {
		persistSpecialCharacterEntity( scope );
		scope.inSession( em -> {
			final String result = em.createQuery( "select json_value(e.json, :path) from EntityWithJson e where e.id = 2", String.class )
					.setParameter( "path", "$.\"a'b\"" )
					.getSingleResult();
			assertEquals( "x'y", result );
		} );
	}

	@Test
	@SkipForDialect(dialectClass = H2Dialect.class, reason = "The H2 emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = CockroachDialect.class, reason = "The CockroachDB emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SingleStoreDialect.class, reason = "The SingleStore emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = DB2Dialect.class, reason = "DB2 doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SpannerDialect.class, reason = "Spanner's JSONPath doesn't support the \\\\ escape sequence in quoted member names")
	@SkipForDialect(dialectClass = SpannerPostgreSQLDialect.class, reason = "The Spanner PostgreSQL emulation doesn't support quoted member names in JSON paths")
	public void testPathBackslashRoundTrip(SessionFactoryScope scope) {
		persistSpecialCharacterEntity( scope );
		scope.inSession( em -> {
			// The JSON path escape sequence \\ denotes a single backslash in the member name.
			// If the backslashes were not properly escaped in the SQL literal on databases that
			// treat the backslash as escape character, the path would contain \b instead
			final String result = em.createQuery( "select json_value(e.json, :path) from EntityWithJson e where e.id = 2", String.class )
					.setParameter( "path", "$.\"a\\\\b\"" )
					.getSingleResult();
			assertEquals( "x\\y", result );
		} );
	}

	static void persistSpecialCharacterEntity(SessionFactoryScope scope) {
		scope.inTransaction( em -> {
			EntityWithJson entity = new EntityWithJson();
			entity.setId( 2L );
			entity.getJson().put( "a'b", "x'y" );
			entity.getJson().put( "a\\b", "x\\y" );
			em.persist( entity );
		} );
	}

	@Test
	@RequiresDialect(SpannerPostgreSQLDialect.class)
	public void testSpannerPostgreSQLNullAndEdgeCases(SessionFactoryScope scope) {
		scope.inTransaction( em -> {
			EntityWithJson nullDoc = new EntityWithJson();
			nullDoc.setId( 2L );
			nullDoc.setJson( null );
			em.persist( nullDoc );
		} );
		scope.inSession( em -> {
			// SQL NULL document in SELECT and 3-valued logic in WHERE / WHERE NOT
			assertNull( em.createQuery( "select json_value(e.json, '$.theString') from EntityWithJson e where e.id = 2", String.class )
					.getSingleResult() );
			assertEquals( List.of( 1L ), em.createQuery( "select e.id from EntityWithJson e where json_value(e.json, '$.theString') = 'abc'", Long.class )
					.getResultList() );
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where not (json_value(e.json, '$.theString') = 'abc')", Long.class )
					.getResultList() );
			assertNull( em.createQuery( "select json_value(null, '$.theString') from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );

			// SQL NULL path literal, bound NULL path parameter, and bound NULL passing parameter
			assertNull( em.createQuery( "select json_value(e.json, null) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertNull( em.createQuery( "select json_value(e.json, :path returning Integer) from EntityWithJson e where e.id = 1", Integer.class )
					.setParameter( "path", null )
					.getSingleResult() );
			assertNull( em.createQuery( "select json_value(e.json, '$.theArray[$idx]' passing :idx as idx) from EntityWithJson e where e.id = 1", String.class )
					.setParameter( "idx", null )
					.getSingleResult() );

			// Root path '$' on scalar JSON and empty/malformed/non-literal paths
			assertEquals( "hello", em.createQuery( "select json_value('\"hello\"', '$') from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertEquals( 42, em.createQuery( "select json_value('42', '$' returning Integer) from EntityWithJson e where e.id = 1", Integer.class )
					.getSingleResult() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, '') from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, 'theString') from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, concat('$.', cast(e.id as String))) from EntityWithJson e", String.class ).getResultList() );

			// Supported vs rejected error/empty behaviors, binary returning type, and missing passing parameter
			assertNull( em.createQuery( "select json_value(e.json, '$.missing' null on empty error on error) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, '$.theString' returning binary) from EntityWithJson e", byte[].class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, '$.theString' null on error) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, '$.theString' default 'x' on error) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, '$.theString' error on empty) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, '$.theString' default 'x' on empty) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_value(e.json, '$.theArray[$missing]') from EntityWithJson e", String.class ).getResultList() );
		} );
	}

}
