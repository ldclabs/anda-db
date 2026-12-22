//! Writing and reading typed values through `serde` must agree with the CBOR
//! route it bypasses: `T -> Cbor -> FieldType::extract` on write and
//! `FieldValue -> CBOR bytes -> T` on read.
use anda_db_schema::{ByteBufB64, Cbor, FieldKey, Ft, Fv, Json, bf16};
use cbor2::{RawValue, Simple, tag::AllowAny, tag::RequireExact};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use serde_bytes::ByteBuf;
use serde_json::json;
use std::{
    collections::{BTreeMap, BTreeSet},
    fmt::Debug,
    net::{IpAddr, SocketAddr},
    time::Duration,
};

/// Receives every (value, type) pair of the corpus below.
trait Probe {
    fn write<T: Serialize>(&mut self, label: &str, value: &T, ft: Option<&Ft>);
    fn read<T: DeserializeOwned + Debug>(&mut self, label: &str, value: &Fv);
}

#[derive(Serialize, Deserialize, Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
enum External {
    Unit,
    New(u8),
    Tup(u8, String),
    St { a: i64, b: Option<String> },
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "t")]
enum Internal {
    A { x: f32 },
    B,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(tag = "t", content = "c")]
enum Adjacent {
    A(u8),
    B { z: Vec<u8> },
    C,
}

#[derive(Serialize, Deserialize, Debug)]
#[serde(untagged)]
enum Untagged {
    N(i64),
    F(f64),
    S(String),
    L(Vec<Untagged>),
}

#[derive(Serialize, Deserialize, Debug)]
struct Flat {
    a: u8,
    #[serde(flatten)]
    rest: BTreeMap<String, Json>,
}

#[derive(Serialize, Deserialize, Debug)]
struct UnitStruct;

#[derive(Serialize, Deserialize, Debug)]
struct Newtype(u64);

#[derive(Serialize, Deserialize, Debug, PartialEq, Eq, PartialOrd, Ord)]
struct TextKey(String);

#[derive(Serialize, Deserialize, Debug)]
struct Pair(u8, i16);

#[derive(Serialize, Deserialize, Debug)]
struct ByteFields {
    #[serde(with = "serde_bytes")]
    a: Vec<u8>,
    b: Vec<u8>,
    c: [u8; 3],
    d: ByteBufB64,
}

#[derive(cbor2::Cbor, Debug)]
struct Keyed {
    #[cbor(key = 1)]
    a: u8,
    #[cbor(key = -2)]
    b: Option<String>,
}

#[derive(cbor2::Cbor, Debug)]
#[cbor(tag = 99)]
struct Tagged {
    a: u8,
}

fn map_of<const N: usize>(entries: [(FieldKey, Ft); N]) -> Ft {
    Ft::Map(BTreeMap::from(entries))
}

fn optional(ft: Ft) -> Ft {
    Ft::Option(Box::new(ft))
}

/// Every field type, plus shapes matching the enum and struct values above.
/// Each is probed bare and optional; `None` leaves the type to be inferred.
fn field_types() -> Vec<Option<Ft>> {
    let struct_type = map_of([("a".into(), Ft::I64), ("b".into(), optional(Ft::Text))]);
    let types = [
        Ft::Bool,
        Ft::I64,
        Ft::U64,
        Ft::F64,
        Ft::F32,
        Ft::Bytes,
        Ft::Text,
        Ft::Json,
        Ft::Vector,
        Ft::Array(vec![]),
        Ft::Array(vec![Ft::Json]),
        Ft::Array(vec![Ft::U64]),
        Ft::Array(vec![Ft::Bytes]),
        Ft::Array(vec![optional(Ft::F64)]),
        Ft::Array(vec![Ft::U64, Ft::Text]),
        Ft::Array(vec![Ft::U64, Ft::F32]),
        map_of([]),
        map_of([("*".into(), Ft::Json)]),
        map_of([("*".into(), Ft::U64)]),
        map_of([("*".into(), Ft::Bytes)]),
        map_of([("*".into(), Ft::Array(vec![]))]),
        map_of([("*".into(), map_of([]))]),
        map_of([(i64::MIN.into(), Ft::Json)]),
        map_of([(i64::MIN.into(), Ft::Text)]),
        map_of([(b"*".into(), Ft::U64)]),
        map_of([("New".into(), Ft::Bytes)]),
        map_of([("Tup".into(), Ft::Json)]),
        map_of([("Tup".into(), Ft::Array(vec![Ft::U64, Ft::Text]))]),
        map_of([("St".into(), Ft::Json)]),
        map_of([("St".into(), optional(Ft::Json))]),
        map_of([("St".into(), struct_type.clone())]),
        map_of([("St".into(), optional(struct_type))]),
        map_of([("a".into(), Ft::U64), ("b".into(), optional(Ft::Json))]),
        map_of([
            ("a".into(), Ft::Bytes),
            ("b".into(), Ft::Bytes),
            ("c".into(), Ft::Bytes),
            ("d".into(), Ft::Bytes),
        ]),
        map_of([(1i64.into(), Ft::U64), ((-2i64).into(), optional(Ft::Text))]),
    ];
    let optionals = types.clone().map(optional);
    types
        .into_iter()
        .chain(optionals)
        .map(Some)
        .chain([None])
        .collect()
}

/// Writes `value` as every type, and reads each stored form back.
fn round_trip<T>(probe: &mut impl Probe, types: &[Option<Ft>], label: &str, value: T)
where
    T: Serialize + DeserializeOwned + Debug,
{
    for ft in types {
        probe.write(label, &value, ft.as_ref());
        if let Ok(stored) = Fv::serialized(&value, ft.as_ref()) {
            probe.read::<T>(label, &stored);
            probe.read::<Json>(label, &stored);
            probe.read::<Fv>(label, &stored);
            probe.read::<Cbor>(label, &stored);
        }
    }
}

fn round_trips(probe: &mut impl Probe) {
    let types = &field_types()[..];
    macro_rules! probe {
        ($($label:literal: $value:expr),+ $(,)?) => {
            $(round_trip(probe, types, $label, $value);)+
        };
    }
    probe! {
        "bool": true,
        "i8": -3i8,
        "u64 max": u64::MAX,
        "i64 min": i64::MIN,
        "i128": -5i128,
        "i128 min": -(1i128 << 64),
        "f32": 0.1f32,
        "f64": 0.1f64,
        "f64 integer": 3.0f64,
        "f64 huge": 1e300f64,
        "nan": f64::NAN,
        "infinity": f64::INFINITY,
        "f32 infinity": f32::NEG_INFINITY,
        "inexact f32": 16_777_217u32,
        "char": 'é',
        "string": "b64:AQID".to_string(),
        "unit": (),
        "none": None::<u8>,
        "some": Some(5u8),
        "nested some": Some(Some(5u8)),
        "unit struct": UnitStruct,
        "newtype": Newtype(9),
        "tuple struct": Pair(1, -2),
        "tuple": (1u8, "a".to_string()),
        "flatten": Flat {
            a: 1,
            rest: BTreeMap::from([("b".into(), json!({"k": [1, -1, 1.5, null]}))]),
        },
        "byte fields": ByteFields {
            a: vec![1],
            b: vec![2, 255],
            c: [1, 2, 3],
            d: vec![9].into(),
        },
        "vec u8": vec![1u8, 2],
        "vec u8 empty": Vec::<u8>::new(),
        "vec u16": vec![1u16, 256],
        "vec i64": vec![-1i64, 3],
        "vec bf16": vec![bf16::from_f32(1.0)],
        "byte buf": ByteBuf::from(vec![1, 2]),
        "byte array": [1u8, 2, 3],
        "set": BTreeSet::from([3u8]),
        "map bool": BTreeMap::from([(true, 1u8)]),
        "map char": BTreeMap::from([('c', 1u8)]),
        "map u64": BTreeMap::from([(u64::MAX, 1u8)]),
        "map i8": BTreeMap::from([(-1i8, "v".to_string())]),
        "map bytes": BTreeMap::from([(vec![1u8, 2], 1u8)]),
        "map boxed bytes": BTreeMap::from([(Box::new(vec![0u8, 255]), 1u8)]),
        "map signed byte array": BTreeMap::from([([0i16, 255], 1u8)]),
        "map negative byte": BTreeMap::from([([-1i8], 1u8)]),
        "map u16 list": BTreeMap::from([(vec![1u16, 256], 1u8)]),
        "map some": BTreeMap::from([(Some(1u8), 1u8)]),
        "map none": BTreeMap::from([(None::<u8>, 1u8)]),
        "map unit": BTreeMap::from([((), 1u8)]),
        "map tuple": BTreeMap::from([((1u8, 2u8), 1u8)]),
        "map newtype": BTreeMap::from([(TextKey("k".into()), 1u8)]),
        "map nested": BTreeMap::from([("a".to_string(), BTreeMap::from([(1u8, [1u8])]))]),
        "json": json!({"a": 1, "b": [true, null, {"c": 1.5}], "d": -2}),
        "json null": Json::Null,
        "duration": Duration::from_millis(1500),
        "ip": "1.2.3.4".parse::<IpAddr>().unwrap(),
        "socket": "1.2.3.4:5".parse::<SocketAddr>().unwrap(),
        "range": 1u8..3,
        "result": Ok::<u8, String>(1),
        "internal": Internal::A { x: 0.5 },
        "internal unit": Internal::B,
        "adjacent": Adjacent::A(1),
        "adjacent struct": Adjacent::B { z: vec![1, 2] },
        "adjacent unit": Adjacent::C,
        "untagged int": Untagged::N(-1),
        "untagged float": Untagged::F(1.0),
        "untagged text": Untagged::S("s".into()),
        "untagged list": Untagged::L(vec![Untagged::N(1), Untagged::F(0.5)]),
        "keyed": Keyed { a: 1, b: Some("z".into()) },
        "vec keyed": vec![Keyed { a: 1, b: None }],
        "tagged": Tagged { a: 1 },
        "optional tag": AllowAny(Some(7), 5u8),
        "absent tag": AllowAny(None, 5u8),
        "vec absent tag": vec![AllowAny(None, 5u8)],
        "exact tag": RequireExact::<u8, 1>(5),
        "simple": Simple::try_from(99).unwrap(),
        "raw": RawValue::serialized(&vec![1u8, 2]).unwrap(),
        "vec raw": vec![RawValue::serialized(&1u8).unwrap()],
        "map raw": BTreeMap::from([("a".to_string(), RawValue::serialized(&1u8).unwrap())]),
    }
    for value in [
        External::Unit,
        External::New(7),
        External::Tup(1, "x".into()),
        External::St { a: -1, b: None },
        External::St {
            a: 1,
            b: Some("y".into()),
        },
    ] {
        probe! {
            "enum": value.clone(),
            "vec enum": vec![value.clone(), value.clone()],
            "map enum": BTreeMap::from([(value.clone(), 1u8)]),
            "some enum": Some(value),
        }
    }
    let text = |s: &str| Cbor::Text(s.into());
    let one = || Cbor::Integer(1.into());
    for value in [
        Cbor::Bytes(vec![1]),
        Cbor::Tag(5, Box::new(one())),
        Cbor::Array(vec![Cbor::Tag(5, Box::new(one()))]),
        Cbor::Map(vec![(text("a"), one())]),
        Cbor::Map(vec![(one(), one())]),
        Cbor::Map(vec![(Cbor::Tag(5, Box::new(text("a"))), one())]),
        Cbor::Map(vec![(text("a"), Cbor::Null), (text("a"), Cbor::Null)]),
    ] {
        probe! { "cbor": value }
    }
}

/// Reads stored shapes into Rust types that did not write them.
fn cross_reads(probe: &mut impl Probe) {
    let map = |key: FieldKey| Fv::Map(BTreeMap::from([(key, Fv::U64(1))]));
    for stored in [
        Fv::Null,
        Fv::Bool(true),
        Fv::U64(1),
        Fv::I64(-1),
        Fv::I64(1),
        Fv::F64(1.0),
        Fv::F32(0.1),
        Fv::Text("Unit".into()),
        Fv::Bytes(vec![1, 2]),
        Fv::Array(vec![]),
        Fv::Array(vec![Fv::U64(1), Fv::U64(2)]),
        Fv::Array(vec![Fv::Json(json!(1)), Fv::Null]),
        Fv::Vector(vec![bf16::from_bits(5)]),
        Fv::Map(BTreeMap::new()),
        map("New".into()),
        map("Unit".into()),
        map("a".into()),
        map(1i64.into()),
        map(vec![1u8, 2].into()),
        Fv::Map(BTreeMap::from([
            ("a".into(), Fv::U64(1)),
            ("x".into(), Fv::Null),
        ])),
        Fv::Json(Json::Null),
        Fv::Json(json!(true)),
        Fv::Json(json!(-1)),
        Fv::Json(json!(1.5)),
        Fv::Json(json!("Unit")),
        Fv::Json(json!([1, 2])),
        Fv::Json(json!([1, "a"])),
        Fv::Json(json!({})),
        Fv::Json(json!({"Unit": null})),
        Fv::Json(json!({"New": 1})),
        Fv::Json(json!({"New": 1, "Unit": null})),
        Fv::Json(json!({"Tup": [1, "a"]})),
        Fv::Json(json!({"St": {"a": 1}})),
        Fv::Json(json!({"a": 1, "b": "z"})),
        Fv::Json(json!({"t": "A", "x": 0.5})),
    ] {
        macro_rules! read {
            ($($ty:ty),+ $(,)?) => { $(probe.read::<$ty>("cross", &stored);)+ };
        }
        read!(
            bool,
            u8,
            i64,
            u64,
            i128,
            f32,
            f64,
            char,
            String,
            Box<str>,
            (),
            Option<u8>,
            Option<Option<String>>,
            Vec<u8>,
            Vec<u64>,
            Vec<f32>,
            Vec<String>,
            [u8; 1],
            [u8; 2],
            (u8,),
            (u8, u8),
            BTreeSet<u8>,
            ByteBuf,
            ByteBufB64,
            BTreeMap<String, u8>,
            BTreeMap<TextKey, u8>,
            BTreeMap<char, u8>,
            BTreeMap<i64, u8>,
            BTreeMap<u8, u8>,
            BTreeMap<bool, u8>,
            External,
            Option<External>,
            Internal,
            Adjacent,
            Untagged,
            Flat,
            UnitStruct,
            Newtype,
            Pair,
            Keyed,
            Tagged,
            Duration,
            Json,
            Fv,
            FieldKey,
            Cbor,
            serde::de::IgnoredAny,
        );
    }
}

struct CborRoute {
    cases: usize,
    differences: Vec<String>,
}

impl CborRoute {
    fn compare<T: Debug>(
        &mut self,
        case: String,
        direct: Result<T, String>,
        cbor: Result<T, String>,
    ) {
        self.cases += 1;
        // Error wording differs between the routes; the outcome must not.
        let same = match (&direct, &cbor) {
            (Ok(a), Ok(b)) => format!("{a:?}") == format!("{b:?}"),
            (a, b) => a.is_err() && b.is_err(),
        };
        if !same {
            self.differences
                .push(format!("{case}\n  direct: {direct:?}\n  cbor:   {cbor:?}"));
        }
    }
}

impl Probe for CborRoute {
    fn write<T: Serialize>(&mut self, label: &str, value: &T, ft: Option<&Ft>) {
        let direct = Fv::serialized(value, ft).map_err(|err| err.to_string());
        let cbor = Cbor::serialized(value)
            .map_err(|err| err.to_string())
            .and_then(|value| {
                match ft {
                    Some(ft) => ft.extract(value),
                    None => Fv::try_from(value),
                }
                .map_err(|err| err.to_string())
            });
        self.compare(format!("write {label} as {ft:?}"), direct, cbor);
    }

    fn read<T: DeserializeOwned + Debug>(&mut self, label: &str, value: &Fv) {
        let direct = value.deserialized::<T>().map_err(|err| err.to_string());
        let cbor =
            cbor2::from_slice::<T>(&cbor2::to_vec(value).unwrap()).map_err(|err| err.to_string());
        // JSON has a single number type, so an integer also reads as a float.
        if matches!(value, Fv::Json(_))
            && matches!(&cbor, Err(err) if err.ends_with("expected float"))
        {
            return;
        }
        let ty = std::any::type_name::<T>();
        self.compare(format!("read {label} {value:?} as {ty}"), direct, cbor);
    }
}

#[test]
fn direct_serde_agrees_with_the_cbor_route() {
    let mut route = CborRoute {
        cases: 0,
        differences: Vec::new(),
    };
    round_trips(&mut route);
    cross_reads(&mut route);
    assert!(route.cases > 10_000, "only {} cases", route.cases);
    assert!(
        route.differences.is_empty(),
        "{} of {} cases differ:\n{}",
        route.differences.len(),
        route.cases,
        route.differences.join("\n")
    );
}

/// The one intended difference on write: CBOR stores an integer beyond 64 bits
/// as bignum bytes, which would silently turn a number into `Bytes`.
#[test]
fn integers_beyond_64_bits_are_rejected() {
    for ft in field_types() {
        assert!(Fv::serialized(&(1u128 << 70), ft.as_ref()).is_err());
        assert!(Fv::serialized(&(1i128 << 65), ft.as_ref()).is_err());
        assert!(Fv::serialized(&(-(1i128 << 65)), ft.as_ref()).is_err());
    }
}

/// Test threads have the default 2 MiB stack of a spawned thread, and an
/// unoptimized build has the largest frames.
#[test]
fn the_deepest_values_fit_a_spawned_thread() {
    fn nested(depth: usize) -> Json {
        (0..depth).fold(json!(1), |value, i| match i % 2 {
            0 => json!([value]),
            _ => json!({ "k": value }),
        })
    }

    let limit = anda_db_schema::MAX_CONVERSION_DEPTH;
    for ft in [None, Some(Ft::Json), Some(map_of([]))] {
        let value = nested(limit);
        let stored = Fv::serialized(&value, ft.as_ref()).unwrap();
        assert_eq!(stored.deserialized::<Json>().unwrap(), value);

        let err = Fv::serialized(&nested(limit + 2), ft.as_ref()).unwrap_err();
        assert!(err.to_string().contains("nesting depth"), "{err}");
    }
}
