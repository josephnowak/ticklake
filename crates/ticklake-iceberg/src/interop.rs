//! The same catalog as an `iceberg::Catalog`, for DataFusion and for the transactions of `iceberg-rust`.

use std::collections::HashMap;

use async_trait::async_trait;
use iceberg::table::Table;
use iceberg::{
    Catalog as IcebergCatalog, Error as IcebergError, ErrorKind, Namespace, NamespaceIdent, Result, TableCommit,
    TableCreation, TableIdent,
};
use ticklake_core::Error;

use crate::catalog::{NewTable, no_namespace, version_of, version_of_table};
use crate::convert::{ours, theirs};
use crate::{Catalog, storage::key_of};

fn single(namespace: &NamespaceIdent) -> Result<&str> {
    match namespace.as_ref().as_slice() {
        [one] => Ok(one),
        _ => Err(theirs(Error::invalid(format!("namespaces are not nested: {namespace}")))),
    }
}

fn named(namespace: &str) -> NamespaceIdent {
    NamespaceIdent::new(namespace.into())
}

#[async_trait]
impl IcebergCatalog for Catalog {
    async fn list_namespaces(&self, parent: Option<&NamespaceIdent>) -> Result<Vec<NamespaceIdent>> {
        if parent.is_some() {
            return Ok(Vec::new());
        }
        Ok(self.namespaces().await.map_err(theirs)?.iter().map(|name| named(name)).collect())
    }

    async fn create_namespace(
        &self,
        namespace: &NamespaceIdent,
        properties: HashMap<String, String>,
    ) -> Result<Namespace> {
        let sorted = properties.clone().into_iter().collect();
        Self::create_namespace(self, single(namespace)?, sorted).await.map_err(theirs)?;
        Ok(Namespace::with_properties(namespace.clone(), properties))
    }

    async fn get_namespace(&self, namespace: &NamespaceIdent) -> Result<Namespace> {
        let name = single(namespace)?;
        let found = self.names().await.map_err(theirs)?.namespaces.remove(name);
        let found = found.ok_or_else(|| theirs(no_namespace(name)))?;
        Ok(Namespace::with_properties(namespace.clone(), found.properties.into_iter().collect()))
    }

    async fn namespace_exists(&self, namespace: &NamespaceIdent) -> Result<bool> {
        Ok(self.names().await.map_err(theirs)?.namespaces.contains_key(single(namespace)?))
    }

    async fn update_namespace(&self, namespace: &NamespaceIdent, properties: HashMap<String, String>) -> Result<()> {
        let name = single(namespace)?;
        let wanted: std::collections::BTreeMap<_, _> = properties.into_iter().collect();
        let change = self.rename(|names, _| {
            let found = names.namespaces.get_mut(name).ok_or_else(|| no_namespace(name))?;
            Ok(std::mem::replace(&mut found.properties, wanted.clone()) != wanted)
        });
        change.await.map_err(theirs)
    }

    async fn drop_namespace(&self, namespace: &NamespaceIdent) -> Result<()> {
        Self::drop_namespace(self, single(namespace)?).await.map_err(theirs)
    }

    async fn list_tables(&self, namespace: &NamespaceIdent) -> Result<Vec<TableIdent>> {
        let found = self.tables(single(namespace)?).await.map_err(theirs)?;
        found.iter().map(|name| TableIdent::from_strs(name.split('.'))).collect()
    }

    async fn create_table(&self, namespace: &NamespaceIdent, creation: TableCreation) -> Result<Table> {
        let name = format!("{}.{}", single(namespace)?, creation.name);
        if creation.location.is_some() {
            return Err(theirs(Error::invalid("this catalog chooses the locations of its tables")));
        }
        let mut new = NewTable::new(creation.schema);
        new.format = new.format.max(creation.format_version);
        new.partition = creation.partition_spec.unwrap_or_default();
        new.sort = creation.sort_order.unwrap_or(new.sort);
        new.properties = creation.properties;
        Self::create_table(self, &name, new).await.map_err(theirs)
    }

    async fn load_table(&self, table: &TableIdent) -> Result<Table> {
        self.load(&table.to_string()).await.map_err(theirs)
    }

    async fn drop_table(&self, table: &TableIdent) -> Result<()> {
        Self::drop_table(self, &table.to_string()).await.map_err(theirs)
    }

    async fn purge_table(&self, table: &TableIdent) -> Result<()> {
        let name = table.to_string();
        let location = self.location(&name).await.map_err(theirs)?;
        Self::drop_table(self, &name).await.map_err(theirs)?;
        self.io.delete_prefix(location).await
    }

    async fn table_exists(&self, table: &TableIdent) -> Result<bool> {
        Ok(self.names().await.map_err(theirs)?.tables.contains_key(&table.to_string()))
    }

    async fn rename_table(&self, from: &TableIdent, to: &TableIdent) -> Result<()> {
        Self::rename_table(self, &from.to_string(), &to.to_string()).await.map_err(theirs)
    }

    async fn register_table(&self, table: &TableIdent, metadata_location: String) -> Result<Table> {
        let location = metadata_location.rsplit_once("/metadata/").map(|(location, _)| location);
        let Some(location) = location.filter(|_| version_of(&metadata_location).is_some()) else {
            return Err(theirs(Error::invalid(format!("{metadata_location} is not from this catalog"))));
        };
        key_of(&self.root, location).map_err(theirs)?;
        self.register(&table.to_string(), location).await.map_err(theirs)?;
        self.load(&table.to_string()).await.map_err(theirs)
    }

    /// One attempt: the transaction that calls this retries.
    async fn update_table(&self, mut commit: TableCommit) -> Result<Table> {
        let name = commit.identifier().to_string();
        let table = self.load(&name).await.map_err(theirs)?;
        for requirement in commit.take_requirements() {
            requirement.check(Some(table.metadata()))?;
        }
        let mut builder = table.metadata().clone().into_builder(table.metadata_location().map(str::to_owned));
        for update in commit.take_updates() {
            builder = update.apply(builder)?;
        }
        let version = version_of_table(&table).map_err(theirs)? + 1;
        let next = builder.build()?.metadata;
        if next.location() != table.metadata().location() {
            return Err(IcebergError::new(ErrorKind::FeatureUnsupported, "tables do not move"));
        }
        self.put_version(&name, next, version).await.map_err(|error| theirs(ours(theirs(error))))
    }
}
