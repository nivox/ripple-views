# Commerce domain example (background draft)

Status: illustrative source/view shapes. The authoritative entity, subscription,
and coverage contracts are in [system design](../docs/design.md) and
[data model](../docs/data-model.md). The executable commerce fixture is described
in [the prototype guide](../docs/prototype.md); it exercises a smaller set of
entities and fields than this example. Dynamic project/view selection remains
a full-system design target; the prototype uses immutable configuration.

This example describes platform-defined entity types, view definitions, and view document shapes. Every collection instance belongs to one project; IDs and references are resolved within that project's source namespace. The broader project-selection design is discussed in [design-spec.md](design-spec.md). The illustrative `version` fields below are output data versions, not engine `storageVersion` or impact resolution `pendingRevision`; production output ordering also includes the view definition version and project/subscription namespace.

# Source entities:

```
Category:
    - id: UUID
    - lastModifiedAt: Instant
    - parent: Category
    - name: String

Product:
    - id: UUID
    - lastModifiedAt: Instant
    - categories: List[Category]
    - name: String
    - description: String

Variant:
    - id: UUID
    - lastModifiedAt: Instant
    - product: UUID
    - sku: String (unique)
    - attributes: Map[String, String]

Price:
    - id: UUID
    - lastModifiedAt: Instant
    - sku: String
    - channel: String
    - currency: String
    - centAmount: Int
    - active: Boolean
    - validFrom: Instant
    - validTo: Instant

Store:
    - id: UUID
    - lastModifiedAt: Instant
    - name: String
    - channels: List[String]
    - products: List[UUID]
```

# View definitions and document schemas

## Product view definition

This view definition produces Product view documents that can be used to query products by expressing
filters on any of the associated entities.

```
Product:
    - version: Instant
    - id: UUID
    - categories: List[UUID] # reference to Category
    - ancestorCategories: List[UUID] # reference to Category
    - stores: List[UUID] # reference to Store
    - variants: List[ # embedded Variant data
       Variant(
        - id: UUID
        - sku: String
        - attributes: Map[String, String]
        - prices: List[ # embedded Price data
            Price(
                - id: UUID
                - channel: String
                - currency: String
                - centAmount: Int
            )
        ]
       )
    ]
```

## Price view definition

This view definition produces Price view documents containing selected fields from each source entity.

```
Price:
    - version: Instant
    - id: UUID
    - sku: String
    - channel: String
    - currency: String
    - centAmount: Int
    - active: Boolean
    - validFrom: Instant
    - validTo: Instant
```

## Store view definition

This view definition produces Store view documents containing selected fields from each source entity.

```
Store:
    - version: Instant
    - id: UUID
    - name: String
    - channels: List[String]
```

# Example

## Source entities

### Category collection

```
[
    {
        id: <cat-men-uuid>
        lastModifiedAt: <ts>
        parent: null
        name: "Men"
    },
    {
        id: <cat-women-uuid>
        lastModifiedAt: <ts>
        parent: null
        name: "Women"
    },
    {
        id: <cat-men-shirt-uuid>
        lastModifiedAt: <ts>
        parent: <cat-men-uuid>
        name: "Men Shirts"
    },
    {
        id: <cat-women-shirt-uuid>
        lastModifiedAt: <ts>
        parent: <cat-women-uuid>
        name: "Woman Shirts"
    }
]
```

### Product collection

```
[
  {
    id: <p1-uuid>
    lastModifiedAt: <ts>
    categories: List[<cat-men-shirt-uuid>]
    name: "Simple Shirt"
    description: "Simple short for men"
  },
  {
    id: <p2-uuid>
    lastModifiedAt: <ts>
    categories: List[<cat-women-shirt-uuid>]
    name: "Simple Shirt"
    description: "Simple short for women"
  }
]
```

### Variant collection

```
[
  {
    id: <p1v1-uuid>
    lastModifiedAt: <ts>
    product: <p1-uuid>
    sku: "<p1v1-sku>"
    attributes: Map[
        color: "red"
        size: "m"
    ]
  },
  {
    id: <p1v2-uuid>
    lastModifiedAt: <ts>
    product: <p1-uuid>
    sku: "<p1v2-sku>"
    attributes: Map[
        color: "green"
        size: "m"
    ]
  },
  {
    id: <p2v1-uuid>
    lastModifiedAt: <ts>
    product: <p2-uuid>
    sku: "<p2v1-sku>"
    attributes: Map[
        color: "blue"
        size: "s"
    ]
  },
  {
    id: <p2v2-uuid>
    lastModifiedAt: <ts>
    product: <p2-uuid>
    sku: "<p2v2-sku>"
    attributes: Map[
        color: "black"
        size: "s"
    ]
  }
]
```

### Price collection

```
[
  {
    id: <p1v1p1-uuid>
    lastModifiedAt: <ts>
    sku: <p1v1-sku>
    channel: <channel1>
    currency: "EUR"
    centAmount: 100
    active: true
    validFrom: null
    validTo: null
  },
  {
    id: <p1v1p2-uuid>
    lastModifiedAt: <ts>
    sku: <p1v1-sku>
    channel: <channel2>
    currency: "EUR"
    centAmount: 99
    active: false
    validFrom: null
    validTo: null
  },
  {
    id: <p1v2p1-uuid>
    lastModifiedAt: <ts>
    sku: <p1v2-sku>
    channel: <channel1>
    currency: "EUR"
    centAmount: 98
    active: false
    validFrom: null
    validTo: null
  },
  {
    id: <p1v2p2-uuid>
    lastModifiedAt: <ts>
    sku: <p1v2-sku>
    channel: <channel2>
    currency: "EUR"
    centAmount: 97
    active: true
    validFrom: null
    validTo: null
  },
  {
    id: <p2v1p1-uuid>
    lastModifiedAt: <ts>
    sku: <p2v1-sku>
    channel: <channel1>
    currency: "EUR"
    centAmount: 100
    active: true
    validFrom: null
    validTo: null
  },
  {
    id: <p2v1p2-uuid>
    lastModifiedAt: <ts>
    sku: <p2v1-sku>
    channel: <channel2>
    currency: "EUR"
    centAmount: 99
    active: false
    validFrom: null
    validTo: null
  },
  {
    id: <p2v2p1-uuid>
    lastModifiedAt: <ts>
    sku: <p2v2-sku>
    channel: <channel1>
    currency: "EUR"
    centAmount: 98
    active: false
    validFrom: null
    validTo: null
  },
  {
    id: <p2v2p2-uuid>
    lastModifiedAt: <ts>
    sku: <p2v2-sku>
    channel: <channel2>
    currency: "EUR"
    centAmount: 97
    active: true
    validFrom: null
    validTo: null
  }
]
```

### Store collection

```
[
  {
    id: <store1-uuid>
    lastModifiedAt: <ts>
    name: "Store 1"
    channels: List[<channel1>]
    products: List[<p1-uuid>, <p2-uuid>]
  },
  {
    id: <store2-uuid>
    lastModifiedAt: <ts>
    name: "Store 2"
    channels: List[<channel2>]
    products: List[<p1-uuid>, <p2-uuid>]
  },
]
```

## Materialized views

Each collection below is a materialized view; each item is a view document. Embedded Variant and Price data in a Product document are not separate view subscriptions.

### Product view documents

```
[
  {
    - version: <ts>
    - id: <p1-uuid>
    - categories: [<cat-men-shirt-uuid>]
    - ancestorCategories: [<cat-men-uuid>, <cat-men-shirt-uuid>]
    - stores: [<store1-uuid>, <store2-uuid>]
    - variants: [
        {
          id: <p1v1-uuid>
          sku: <p1v1-sku>
          attributes: {
            color: "red"
            size: "m"
          }
          prices: [
            {
              id: <p1v1p1-uuid>
              channel: <channel1>
              currency: "EUR"
              centAmount: 100
            }
          ]
        },
        {
          id: <p1v2-uuid>
          sku: <p1v2-sku>
          attributes: {
            color: "green"
            size: "m"
          }
          prices: [
            {
              id: <p1v2p2-uuid>
              channel: <channel2>
              currency: "EUR"
              centAmount: 97
            }
          ]
        }
    ]
  },
  {
    - version: <ts>
    - id: <p2-uuid>
    - categories: [<cat-women-shirt-uuid>]
    - ancestorCategories: [<cat-women-uuid>, <cat-women-shirt-uuid>]
    - stores: [<store1-uuid>, <store2-uuid>]
    - variants: [
        {
          id: <p2v1-uuid>
          sku: <p2v1-sku>
          attributes: {
            color: "blue"
            size: "s"
          }
          prices: [
            {
              id: <p2v1p1-uuid>
              channel: <channel1>
              currency: "EUR"
              centAmount: 100
            }
          ]
        },
        {
          id: <p2v2-uuid>
          sku: <p2v2-sku>
          attributes: {
            color: "black"
            size: "s"
          }
          prices: [
            {
              id: <p2v2p2-uuid>
              channel: <channel2>
              currency: "EUR"
              centAmount: 97
            }
          ]
        }
    ]
  }
]
```

### Price view documents

```
[
  {
    version: <ts>
    id: <p1v1p1-uuid>
    sku: <p1v1-sku>
    channel: <channel1>
    currency: "EUR"
    centAmount: 100
    active: true
    validFrom: null
    validTo: null
  },
  {
    version: <ts>
    id: <p1v1p2-uuid>
    sku: <p1v1-sku>
    channel: <channel2>
    currency: "EUR"
    centAmount: 99
    active: false
    validFrom: null
    validTo: null
  },
  {
    version: <ts>
    id: <p1v2p1-uuid>
    sku: <p1v2-sku>
    channel: <channel1>
    currency: "EUR"
    centAmount: 98
    active: false
    validFrom: null
    validTo: null
  },
  {
    version: <ts>
    id: <p1v2p2-uuid>
    sku: <p1v2-sku>
    channel: <channel2>
    currency: "EUR"
    centAmount: 97
    active: true
    validFrom: null
    validTo: null
  },
  {
    version: <ts>
    id: <p2v1p1-uuid>
    sku: <p2v1-sku>
    channel: <channel1>
    currency: "EUR"
    centAmount: 100
    active: true
    validFrom: null
    validTo: null
  },
  {
    version: <ts>
    id: <p2v1p2-uuid>
    sku: <p2v1-sku>
    channel: <channel2>
    currency: "EUR"
    centAmount: 99
    active: false
    validFrom: null
    validTo: null
  },
  {
    version: <ts>
    id: <p2v2p1-uuid>
    sku: <p2v2-sku>
    channel: <channel1>
    currency: "EUR"
    centAmount: 98
    active: false
    validFrom: null
    validTo: null
  },
  {
    version: <ts>
    id: <p2v2p2-uuid>
    sku: <p2v2-sku>
    channel: <channel2>
    currency: "EUR"
    centAmount: 97
    active: true
    validFrom: null
    validTo: null
  }
]
```

### Store materializeion

```
[
  {
    version: <ts>
    id: <store1-uuid>
    name: "Store 1"
    channels: [<channe1>]
  },
  {
    version: <ts>
    id: <store2-uuid>
    name: "Store 2"
    channels: [<channe2>]
  }
]
```
