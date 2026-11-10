#ifndef RDMA_DADA_TESTS_NUMERICAL_EVIDENCE_H_
#define RDMA_DADA_TESTS_NUMERICAL_EVIDENCE_H_

#include <cmath>
#include <cstddef>
#include <cstdint>
#include <fstream>
#include <iomanip>
#include <limits>
#include <ostream>
#include <string>
#include <vector>

namespace numerical_evidence {

struct ErrorEvidence {
    double max_absolute;
    double max_relative;
    std::uint64_t nan_count;
    std::uint64_t inf_count;

    ErrorEvidence()
        : max_absolute(0.0), max_relative(0.0), nan_count(0), inf_count(0) {}
};

struct TensorEvidence {
    std::string order;
    std::string sample_format;
    std::vector<std::uint64_t> shape;
    std::uint64_t bytes;
    std::vector<std::string> products;
};

struct CaseEvidence {
    std::string case_id;
    TensorEvidence input;
    TensorEvidence output;
    double absolute_tolerance;
    double relative_tolerance;
    ErrorEvidence errors;
    std::string integration_operation;
    std::uint64_t integration_length;
    std::vector<std::string> derived_products;
    std::vector<std::uint64_t> derived_shape;
    ErrorEvidence derived_errors;

    CaseEvidence()
        : absolute_tolerance(0.0), relative_tolerance(0.0),
          integration_length(0) {}
};

inline void AccumulateError(double actual, double expected,
                            ErrorEvidence* evidence) {
    if (std::isnan(actual)) {
        ++evidence->nan_count;
        return;
    }
    if (std::isinf(actual)) {
        ++evidence->inf_count;
        return;
    }
    const double absolute = std::fabs(actual - expected);
    double relative = 0.0;
    if (expected != 0.0) {
        relative = absolute / std::fabs(expected);
    } else if (absolute != 0.0) {
        relative = std::numeric_limits<double>::infinity();
    }
    if (absolute > evidence->max_absolute) evidence->max_absolute = absolute;
    if (relative > evidence->max_relative) evidence->max_relative = relative;
}

template <typename Actual, typename Expected>
ErrorEvidence MeasureReal(const Actual* actual, const Expected* expected,
                          std::size_t count) {
    ErrorEvidence evidence;
    for (std::size_t i = 0; i < count; ++i) {
        AccumulateError(static_cast<double>(actual[i]),
                        static_cast<double>(expected[i]), &evidence);
    }
    return evidence;
}

template <typename ActualComplex, typename ExpectedComplex>
ErrorEvidence MeasureComplex(const ActualComplex* actual,
                             const ExpectedComplex* expected,
                             std::size_t count) {
    ErrorEvidence evidence;
    for (std::size_t i = 0; i < count; ++i) {
        AccumulateError(static_cast<double>(actual[i].real),
                        static_cast<double>(expected[i].real), &evidence);
        AccumulateError(static_cast<double>(actual[i].imag),
                        static_cast<double>(expected[i].imag), &evidence);
    }
    return evidence;
}

inline std::string Escape(const std::string& value) {
    std::string result;
    for (std::string::const_iterator it = value.begin(); it != value.end(); ++it) {
        if (*it == '\\' || *it == '"') result.push_back('\\');
        result.push_back(*it);
    }
    return result;
}

inline void WriteStrings(std::ostream& output,
                         const std::vector<std::string>& values) {
    output << '[';
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) output << ',';
        output << '"' << Escape(values[i]) << '"';
    }
    output << ']';
}

inline void WriteShape(std::ostream& output,
                       const std::vector<std::uint64_t>& values) {
    output << '[';
    for (std::size_t i = 0; i < values.size(); ++i) {
        if (i != 0) output << ',';
        output << values[i];
    }
    output << ']';
}

inline void WriteTensor(std::ostream& output, const TensorEvidence& tensor) {
    output << "{\"order\":\"" << Escape(tensor.order)
           << "\",\"sample_format\":\"" << Escape(tensor.sample_format)
           << "\",\"shape\":";
    WriteShape(output, tensor.shape);
    output << ",\"bytes\":" << tensor.bytes;
    if (!tensor.products.empty()) {
        output << ",\"products\":";
        WriteStrings(output, tensor.products);
    }
    output << '}';
}

inline void WriteErrors(std::ostream& output, const ErrorEvidence& errors) {
    output << "{\"max_absolute\":" << errors.max_absolute
           << ",\"max_relative\":" << errors.max_relative
           << ",\"nan_count\":" << errors.nan_count
           << ",\"inf_count\":" << errors.inf_count << '}';
}

inline bool WriteEvidence(const std::string& path, const std::string& module,
                          const std::string& backend,
                          const std::vector<CaseEvidence>& cases,
                          bool passed) {
    std::ofstream output(path.c_str(), std::ios::out | std::ios::trunc);
    if (!output) return false;
    output << std::setprecision(17)
           << "{\"schema_version\":1,\"module\":\"" << Escape(module)
           << "\",\"backend\":\"" << Escape(backend) << "\",\"cases\":[";
    for (std::size_t i = 0; i < cases.size(); ++i) {
        if (i != 0) output << ',';
        const CaseEvidence& item = cases[i];
        output << "{\"case_id\":\"" << Escape(item.case_id) << "\",\"input\":";
        WriteTensor(output, item.input);
        output << ",\"output\":";
        WriteTensor(output, item.output);
        output << ",\"absolute_tolerance\":" << item.absolute_tolerance
               << ",\"relative_tolerance\":" << item.relative_tolerance
               << ",\"max_absolute\":" << item.errors.max_absolute
               << ",\"max_relative\":" << item.errors.max_relative
               << ",\"nan_count\":" << item.errors.nan_count
               << ",\"inf_count\":" << item.errors.inf_count;
        if (!item.integration_operation.empty()) {
            output << ",\"integration\":{\"operation\":\""
                   << Escape(item.integration_operation) << "\",\"length\":"
                   << item.integration_length << '}';
        }
        if (!item.derived_products.empty()) {
            output << ",\"derived_reference\":{\"products\":";
            WriteStrings(output, item.derived_products);
            output << ",\"shape\":";
            WriteShape(output, item.derived_shape);
            output << ",\"errors\":";
            WriteErrors(output, item.derived_errors);
            output << '}';
        }
        output << '}';
    }
    output << "],\"test_result\":\"" << (passed ? "PASS" : "FAIL")
           << "\"}\n";
    return output.good();
}

inline TensorEvidence Tensor(const std::string& order,
                             const std::string& sample_format,
                             const std::vector<std::uint64_t>& shape,
                             std::uint64_t bytes) {
    TensorEvidence tensor = {order, sample_format, shape, bytes,
                             std::vector<std::string>()};
    return tensor;
}

}  // namespace numerical_evidence

#endif  // RDMA_DADA_TESTS_NUMERICAL_EVIDENCE_H_
