package org.hibernate.orm.test.function.json;

import java.util.HashMap;
import java.util.List;

import jakarta.persistence.Tuple;
import org.hibernate.HibernateException;
import org.hibernate.JDBCException;
import org.hibernate.QueryException;
import org.hibernate.community.dialect.SingleStoreDialect;
import org.hibernate.dialect.CockroachDialect;
import org.hibernate.dialect.DB2Dialect;
import org.hibernate.dialect.H2Dialect;
import org.hibernate.dialect.MariaDBDialect;
import org.hibernate.dialect.OracleDialect;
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
import org.hibernate.testing.orm.junit.VersionMatchMode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.hibernate.orm.test.function.json.JsonTestHelper.assertNoInjection;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * @author Christian Beikov
 */
@DomainModel(annotatedClasses = EntityWithJson.class)
@SessionFactory(useCollectingStatementObserver = true)
@RequiresDialectFeature( feature = DialectFeatureChecks.SupportsJsonExists.class)
public class JsonExistsTest {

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
			//tag::hql-json-exists-example[]
			List<Boolean> results = em.createQuery( "select json_exists(e.json, '$.theString') from EntityWithJson e", Boolean.class )
					.getResultList();
			//end::hql-json-exists-example[]
			assertEquals( 1, results.size() );
		} );
	}

	@Test
	@SkipForDialect(dialectClass = OracleDialect.class, majorVersion = 23, versionMatchMode = VersionMatchMode.OLDER, reason = "Oracle bug in versions before 23")
	public void testPassing(SessionFactoryScope scope) {
		scope.inSession( em -> {
			//tag::hql-json-exists-passing-example[]
			List<Boolean> results = em.createQuery( "select json_exists(e.json, '$.theArray[$idx]' passing 1 as idx) from EntityWithJson e", Boolean.class )
					.getResultList();
			//end::hql-json-exists-passing-example[]
			assertEquals( 1, results.size() );
		} );
	}

	@Test
	@SkipForDialect(dialectClass = MariaDBDialect.class, reason = "MariaDB reports the error 4038 as warning and simply returns null")
	public void testOnError(SessionFactoryScope scope) {
		scope.inSession( em -> {
			try {
				//tag::hql-json-exists-on-error-example[]
				em.createQuery( "select json_exists('invalidJson', '$.theInt' error on error) from EntityWithJson e")
						.getResultList();
				//end::hql-json-exists-on-error-example[]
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
	public void testPathInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_exists(e.json, :path) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPassingInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_exists(e.json, '$[$a]' passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPathPassingInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_exists(e.json, :path passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$'--" )
					.setParameter( "val", "'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPathBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_exists(e.json, :path) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$\\'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPassingBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_exists(e.json, '$[$a]' passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "val", "\\'--" )
					.getResultList();
		} );
	}

	@Test
	public void testPathPassingBackslashInjection(SessionFactoryScope scope) {
		assertNoInjection( scope, em -> {
			em.createQuery( "select json_exists(e.json, :path passing :val as a) from EntityWithJson e", Tuple.class )
					.setParameter( "path", "$\\'--" )
					.setParameter( "val", "\\'--" )
					.getResultList();
		} );
	}

	@Test
	@SkipForDialect(dialectClass = H2Dialect.class, reason = "The H2 emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SQLServerDialect.class, reason = "The SQL Server emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = CockroachDialect.class, reason = "The CockroachDB emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SingleStoreDialect.class, reason = "The SingleStore emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = DB2Dialect.class, reason = "DB2 doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SpannerPostgreSQLDialect.class, reason = "The Spanner PostgreSQL emulation doesn't support quoted member names in JSON paths")
	public void testPathQuoteRoundTrip(SessionFactoryScope scope) {
		JsonValueTest.persistSpecialCharacterEntity( scope );
		scope.inSession( em -> {
			assertEquals( true, em.createQuery( "select json_exists(e.json, :path) from EntityWithJson e where e.id = 2", Boolean.class )
					.setParameter( "path", "$.\"a'b\"" )
					.getSingleResult() );
			assertEquals( false, em.createQuery( "select json_exists(e.json, :path) from EntityWithJson e where e.id = 2", Boolean.class )
					.setParameter( "path", "$.\"a''b\"" )
					.getSingleResult() );
		} );
	}

	@Test
	@SkipForDialect(dialectClass = H2Dialect.class, reason = "The H2 emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SQLServerDialect.class, reason = "The SQL Server emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = CockroachDialect.class, reason = "The CockroachDB emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SingleStoreDialect.class, reason = "The SingleStore emulation doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = DB2Dialect.class, reason = "DB2 doesn't support quoted member names in JSON paths")
	@SkipForDialect(dialectClass = SpannerPostgreSQLDialect.class, reason = "The Spanner PostgreSQL emulation doesn't support quoted member names in JSON paths")
	public void testPathBackslashRoundTrip(SessionFactoryScope scope) {
		JsonValueTest.persistSpecialCharacterEntity( scope );
		scope.inSession( em -> {
			assertEquals( true, em.createQuery( "select json_exists(e.json, :path) from EntityWithJson e where e.id = 2", Boolean.class )
					.setParameter( "path", "$.\"a\\\\b\"" )
					.getSingleResult() );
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
			// SQL NULL document obeys 3-valued logic in WHERE / WHERE NOT (excluded from both),
			// while SELECT wraps predicate functions as boolean (false for unknown)
			assertEquals( false, em.createQuery( "select json_exists(e.json, '$.theString') from EntityWithJson e where e.id = 2", Boolean.class )
					.getSingleResult() );
			assertEquals( List.of( 1L ), em.createQuery( "select e.id from EntityWithJson e where json_exists(e.json, '$.theString')", Long.class )
					.getResultList() );
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where not json_exists(e.json, '$.theString')", Long.class )
					.getResultList() );
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where json_exists(cast(null as String), '$.theString')", Long.class )
					.getResultList() );
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where not json_exists(cast(null as String), '$.theString')", Long.class )
					.getResultList() );

			// JSON null value exists (true) vs missing key (false)
			assertEquals( true, em.createQuery( "select json_exists(e.json, '$.theNull') from EntityWithJson e where e.id = 1", Boolean.class )
					.getSingleResult() );
			assertEquals( false, em.createQuery( "select json_exists(e.json, '$.missing') from EntityWithJson e where e.id = 1", Boolean.class )
					.getSingleResult() );

			// SQL NULL path literal, bound NULL path parameter (3VL in WHERE / WHERE NOT), and bound NULL passing parameter
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where json_exists(e.json, null)", Long.class )
					.getResultList() );
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where not json_exists(e.json, null)", Long.class )
					.getResultList() );
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where json_exists(e.json, :path)", Long.class )
					.setParameter( "path", null )
					.getResultList() );
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where not json_exists(e.json, :path)", Long.class )
					.setParameter( "path", null )
					.getResultList() );
			assertEquals( false, em.createQuery( "select json_exists(e.json, '$.theArray[$idx]' passing :idx as idx) from EntityWithJson e where e.id = 1", Boolean.class )
					.setParameter( "idx", null )
					.getSingleResult() );

			// Root path '$' and empty/malformed paths
			assertEquals( true, em.createQuery( "select json_exists(e.json, '$') from EntityWithJson e where e.id = 1", Boolean.class )
					.getSingleResult() );
			assertEquals( List.of(), em.createQuery( "select e.id from EntityWithJson e where e.id = 2 and not json_exists(e.json, '$')", Long.class )
					.getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_exists(e.json, '') from EntityWithJson e", Boolean.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_exists(e.json, 'theString') from EntityWithJson e", Boolean.class ).getResultList() );

			// Rejected ON ERROR modes
			assertThrows( QueryException.class, () -> em.createQuery( "select json_exists(e.json, '$.theString' true on error) from EntityWithJson e", Boolean.class ).getResultList() );
			assertThrows( QueryException.class, () -> em.createQuery( "select json_exists(e.json, '$.theString' false on error) from EntityWithJson e", Boolean.class ).getResultList() );
		} );
	}

}
