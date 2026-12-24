package org.hibernate.orm.test.function.json;

import java.util.HashMap;
import java.util.List;

import org.hibernate.HibernateException;
import org.hibernate.JDBCException;
import org.hibernate.QueryException;
import org.hibernate.dialect.SQLServerDialect;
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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * @author Christian Beikov
 */
@DomainModel(annotatedClasses = EntityWithJson.class)
@SessionFactory(useCollectingStatementObserver = true)
@RequiresDialectFeature( feature = DialectFeatureChecks.SupportsJsonQuery.class)
public class JsonQueryTest {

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
			//tag::hql-json-query-example[]
			List<Tuple> results = em.createQuery( "select json_query(e.json, '$.theString') from EntityWithJson e", Tuple.class )
					.getResultList();
			//end::hql-json-query-example[]
			assertEquals( 1, results.size() );
		} );
	}

	@Test
	public void testPassing(SessionFactoryScope scope) {
		scope.inSession( em -> {
			//tag::hql-json-query-passing-example[]
			List<Tuple> results = em.createQuery( "select json_query(e.json, '$.theArray[$idx]' passing 1 as idx) from EntityWithJson e", Tuple.class )
					.getResultList();
			//end::hql-json-query-passing-example[]
			assertEquals( 1, results.size() );
		} );
	}

	@Test
	public void testWithWrapper(SessionFactoryScope scope) {
		scope.inSession( em -> {
			//tag::hql-json-query-with-wrapper-example[]
			List<Tuple> results = em.createQuery( "select json_query(e.json, '$.theInt' with wrapper) from EntityWithJson e", Tuple.class )
					.getResultList();
			//end::hql-json-query-with-wrapper-example[]
			assertEquals( 1, results.size() );
		} );
	}

	@Test
	@RequiresDialectFeature(feature = DialectFeatureChecks.SupportsJsonFunctionErrorBehavior.class)
	public void testOnError(SessionFactoryScope scope) {
		scope.inSession( em -> {
			try {
				//tag::hql-json-query-on-error-example[]
				em.createQuery( "select json_query('invalidJson', '$.theInt' error on error) from EntityWithJson e")
						.getResultList();
				//end::hql-json-query-on-error-example[]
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
				//tag::hql-json-query-on-empty-example[]
				em.createQuery("select json_query(e.json, '$.nonExisting' error on empty error on error) from EntityWithJson e" )
						.getResultList();
				//end::hql-json-query-on-empty-example[]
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
	@SkipForDialect(dialectClass = SQLServerDialect.class, reason = "SQL Server implementation requires parsing the JSON path with our limited parser")
	public void testPathInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_query(e.json, :path) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPassingInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_query(e.json, '$[$a]' passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "'--" )
					.getResultList();
		} );
	}

	@Test
	@RequiresDialectFeature(feature = DialectFeatureChecks.SupportsJsonFunctionErrorBehavior.class)
	public void testPassingInjectionError(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_query(e.json, '$[$a]' passing :val as a error on empty) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "'--" )
					.getResultList();
		} );
	}

	@Test
	@SkipForDialect(dialectClass = SQLServerDialect.class, reason = "SQL Server implementation requires parsing the JSON path with our limited parser")
	public void testPathPassingInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_query(e.json, :path passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$'--" )
					.setParameter( "val", "'--" )
					.getResultList();
		} );
	}

	@Test
	@SkipForDialect(dialectClass = SQLServerDialect.class, reason = "SQL Server implementation requires parsing the JSON path with our limited parser")
	public void testPathBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_query(e.json, :path) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$\\'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPassingBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_query(e.json, '$[$a]' passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "\\'--" )
					.getResultList();
		} );
	}

	@Test
	@RequiresDialectFeature(feature = DialectFeatureChecks.SupportsJsonFunctionErrorBehavior.class)
	public void testPassingBackslashInjectionError(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_query(e.json, '$[$a]' passing :val as a error on empty) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "\\'--" )
					.getResultList();
		} );
	}

	@Test
	@SkipForDialect(dialectClass = SQLServerDialect.class, reason = "SQL Server implementation requires parsing the JSON path with our limited parser")
	public void testPathPassingBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_query(e.json, :path passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$\\'--" )
					.setParameter( "val", "\\'--" )
					.getResultList();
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
			// SQL NULL document returns SQL NULL across all wrap modes (never '[null]')
			assertNull( em.createQuery( "select json_query(e.json, '$.theArray') from EntityWithJson e where e.id = 2", String.class )
					.getSingleResult() );
			assertNull( em.createQuery( "select json_query(e.json, '$.theInt' with wrapper) from EntityWithJson e where e.id = 2", String.class )
					.getSingleResult() );
			assertNull( em.createQuery( "select json_query(e.json, '$.theInt' with conditional wrapper) from EntityWithJson e where e.id = 2", String.class )
					.getSingleResult() );
			assertNull( em.createQuery( "select json_query(null, '$.theInt' with wrapper) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );

			// Missing path returns SQL NULL even with wrapper / conditional wrapper
			assertNull( em.createQuery( "select json_query(e.json, '$.missing' with wrapper) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertNull( em.createQuery( "select json_query(e.json, '$.missing' with conditional wrapper) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );

			// WITH CONDITIONAL WRAPPER wraps scalars but does not wrap arrays or objects
			assertEquals( "[1]", em.createQuery( "select json_query(e.json, '$.theInt' with conditional wrapper) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertEquals( "[\"a\", \"b\", \"c\"]", em.createQuery( "select json_query(e.json, '$.theArray' with conditional wrapper) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertTrue( em.createQuery( "select json_query(e.json, '$.theObject' with conditional wrapper) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult().startsWith( "{" ) );
			assertTrue( em.createQuery( "select json_query(e.json, '$' with conditional wrapper) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult().startsWith( "{" ) );

			// SQL NULL path literal, bound NULL path parameter, and bound NULL passing parameter
			assertNull( em.createQuery( "select json_query(e.json, null) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertNull( em.createQuery( "select json_query(e.json, :path with wrapper) from EntityWithJson e where e.id = 1", String.class )
					.setParameter( "path", null )
					.getSingleResult() );
			assertNull( em.createQuery( "select json_query(e.json, '$.theArray[$idx]' passing :idx as idx with wrapper) from EntityWithJson e where e.id = 1", String.class )
					.setParameter( "idx", null )
					.getSingleResult() );

			// Root path '$' and empty/malformed paths
			assertNotNull( em.createQuery( "select json_query(e.json, '$') from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_query(e.json, '') from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_query(e.json, 'theArray') from EntityWithJson e", String.class ).getResultList() );

			// Supported vs rejected error/empty behaviors
			assertNull( em.createQuery( "select json_query(e.json, '$.missing' null on empty error on error) from EntityWithJson e where e.id = 1", String.class )
					.getSingleResult() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_query(e.json, '$.theArray' null on error) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_query(e.json, '$.theArray' empty array on error) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_query(e.json, '$.theArray' empty object on error) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_query(e.json, '$.theArray' error on empty) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_query(e.json, '$.theArray' empty array on empty) from EntityWithJson e", String.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_query(e.json, '$.theArray' empty object on empty) from EntityWithJson e", String.class ).getResultList() );
		} );
	}

}
