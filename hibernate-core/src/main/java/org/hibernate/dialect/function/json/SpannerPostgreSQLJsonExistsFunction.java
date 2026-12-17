package org.hibernate.dialect.function.json;

import java.util.List;

import org.hibernate.QueryException;
import org.hibernate.metamodel.model.domain.ReturnableType;
import org.hibernate.sql.ast.spi.query.expression.JsonExistsErrorBehavior;
import org.hibernate.sql.ast.spi.translation.SqlAstTranslator;
import org.hibernate.sql.spi.SqlAppender;
import org.hibernate.type.spi.TypeConfiguration;

/**
 * Spanner PostgreSQL {@code json_exists} function implemented via {@code #>}.
 */
public class SpannerPostgreSQLJsonExistsFunction extends JsonExistsFunction {

	public SpannerPostgreSQLJsonExistsFunction(TypeConfiguration typeConfiguration) {
		super( typeConfiguration, true, false );
	}

	@Override
	protected void render(
			SqlAppender sqlAppender,
			JsonExistsArguments arguments,
			ReturnableType<?> returnType,
			SqlAstTranslator<?> walker) {
		if ( arguments.errorBehavior() != null && arguments.errorBehavior() != JsonExistsErrorBehavior.ERROR ) {
			throw new QueryException( "Can't emulate on error clause on Spanner PostgreSQL", (String) null );
		}

		final List<JsonPathHelper.JsonPathElement> jsonPathElements =
				SpannerPostgreSQLJsonPathSupport.parseSimpleJsonPath( arguments.jsonPath(), walker );

		sqlAppender.appendSql( "((" );
		SpannerPostgreSQLJsonPathSupport.appendJsonbDocument(
				sqlAppender,
				arguments.jsonDocument(),
				arguments.isJsonType(),
				walker
		);
		sqlAppender.appendSql( "#>" );
		SpannerPostgreSQLJsonPathSupport.appendPathArray(
				sqlAppender,
				jsonPathElements,
				arguments.passingClause(),
				walker
		);
		sqlAppender.appendSql( ") is not null)" );
	}
}
