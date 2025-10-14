/*
Copyright 2022 Seldon Technologies Ltd.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package io.seldon.dataflow.kafka

import io.klogging.noCoLogger
import io.seldon.dataflow.kafka.headers.PipelineNameFilter
import io.seldon.dataflow.kafka.headers.AlibiDetectRemover
import io.seldon.dataflow.kafka.headers.PipelineHeaderSetter
import io.seldon.mlops.chainer.ChainerOuterClass.PipelineTensorMapping
import io.seldon.mlops.chainer.ChainerOuterClass.Batch
import io.seldon.mlops.inference.v2.V2Dataplane.ModelInferRequest
import io.seldon.mlops.inference.v2.V2Dataplane.ModelInferResponse
import org.apache.kafka.streams.kstream.KStream
import org.apache.kafka.streams.kstream.ValueTransformerSupplier

private val logger = noCoLogger(Pipeline::class)

fun <T> KStream<T, TRecord>.filterForPipeline(pipelineName: String): KStream<T, TRecord> {
    logger.info("Starting filtering for pipeline $pipelineName")
    return try {
        val result = this
            .transformValues(ValueTransformerSupplier { PipelineNameFilter(pipelineName) })
            .filterNot { _, value -> value == null }
        logger.info("Finished filtering: $result")
        result
    }
    catch (e: Exception) {
        logger.error("Error while filtering for pipeline $pipelineName: ${e.message}", e)
        throw e
    }
}

fun <T, TRecord> KStream<T, TRecord>.headerRemover(): KStream<T, TRecord> {
    logger.info("Starting header removal process")
    return try {
        val result = this.transformValues(ValueTransformerSupplier { AlibiDetectRemover() })
        logger.info("Successfully removed headers")
        result
    } catch (e: Exception) {
        logger.error("Error during header removal: ${e.message}", e)
        throw e
    }
}

fun <T, TRecord> KStream<T, TRecord>.headerSetter(pipelineName: String): KStream<T, TRecord> {
    logger.info("Starting header setting process for pipeline: $pipelineName")
    return try {
        val result = this.transformValues(ValueTransformerSupplier { PipelineHeaderSetter(pipelineName) })
        logger.info("Successfully set headers for pipeline: $pipelineName")
        result
    } catch (e: Exception) {
        logger.error("Error during header setting for pipeline $pipelineName: ${e.message}", e)
        throw e
    }
}

fun <T> KStream<T, ByteArray>.unmarshallInferenceV2Response(): KStream<T, ModelInferResponse> {
    logger.info("Starting unmarshalling of inference V2 response")
    return try {
        val result = this.mapValues { bytes ->
            try {
                ModelInferResponse.parseFrom(bytes)
            } catch (e: Exception) {
                logger.error("Failed to parse ModelInferResponse from bytes: ${e.message}", e)
                throw e
            }
        }
        logger.info("Successfully unmarshalled inference V2 response")
        result
    } catch (e: Exception) {
        logger.error("Error during unmarshalling of inference V2 response: ${e.message}", e)
        throw e
    }
}

fun <T> KStream<T, ModelInferRequest>.marshallInferenceV2Request(): KStream<T, ByteArray> {
    logger.info("Starting marshalling of inference V2 request")
    return try {
        val result = this.mapValues { request ->
            try {
                request.toByteArray()
            } catch (e: Exception) {
                logger.error("Failed to marshal ModelInferRequest to ByteArray: ${e.message}", e)
                throw e
            }
        }
        logger.info("Successfully marshalled inference V2 request")
        result
    } catch (e: Exception) {
        logger.error("Error during marshalling of inference V2 request: ${e.message}", e)
        throw e
    }
}

fun <T> KStream<T, ByteArray>.unmarshallInferenceV2Request(): KStream<T, ModelInferRequest> {
    logger.info("Starting unmarshalling of inference V2 request")
    return try {
        val result = this.mapValues { bytes ->
            try {
                ModelInferRequest.parseFrom(bytes)
            } catch (e: Exception) {
                logger.error("Failed to parse ModelInferRequest from bytes: ${e.message}", e)
                throw e
            }
        }
        logger.info("Successfully unmarshalled inference V2 request")
        result
    } catch (e: Exception) {
        logger.error("Error during unmarshalling of inference V2 request: ${e.message}", e)
        throw e
    }
}

fun <T> KStream<T, ModelInferResponse>.marshallInferenceV2Response(): KStream<T, ByteArray> {
    logger.info("Starting marshalling of inference V2 response")
    return try {
        val result = this.mapValues { response ->
            try {
                response.toByteArray()
            } catch (e: Exception) {
                logger.error("Failed to marshal ModelInferResponse to ByteArray: ${e.message}", e)
                throw e
            }
        }
        logger.info("Successfully marshalled inference V2 response")
        result
    } catch (e: Exception) {
        logger.error("Error during marshalling of inference V2 response: ${e.message}", e)
        throw e
    }
}



fun <T> KStream<T, ModelInferResponse>.convertToRequest(
    inputPipeline: String,
    inputTopic: TopicName,
    desiredTensors: Set<TensorName>?,
    tensorRenamingList: List<PipelineTensorMapping>
): KStream<T, ModelInferRequest> {
    logger.info("Starting conversion of ModelInferResponse to ModelInferRequest for pipeline: $inputPipeline")
    return try {
        val tensorRenaming = try {
            tensorRenamingList
                .filter { it.pipelineName.equals(inputPipeline) }
                .map { it.topicAndTensor to it.tensorName }
                .toMap()
        } catch (e: Exception) {
            logger.error("Failed to create tensor renaming map for pipeline $inputPipeline: ${e.message}", e)
            throw e
        }

        val result = this.mapValues { inferResponse ->
            try {
                convertToRequest(
                    inferResponse,
                    desiredTensors,
                    tensorRenaming,
                    inputTopic,
                )
            } catch (e: Exception) {
                logger.error("Failed to convert ModelInferResponse to ModelInferRequest: ${e.message}", e)
                throw e
            }
        }
        logger.info("Successfully converted ModelInferResponse to ModelInferRequest for pipeline: $inputPipeline")
        result
    } catch (e: Exception) {
        logger.error("Error during conversion of ModelInferResponse to ModelInferRequest for pipeline $inputPipeline: ${e.message}", e)
        throw e
    }
}


/**
 * Batch model inference requests based on the strategy defined in the pipeline specification
 */
fun KStream<String, ModelInferRequest>.batchMessages(batchProperties: Batch): KStream<String, ModelInferRequest> {
    logger.info("Starting batch processing of ModelInferRequest with batch size: ${batchProperties.size}")
    return try {
        when (batchProperties.size) {
            0 -> {
                logger.info("Batch size is 0, skipping batch processing")
                this
            }
            else -> {
                try {
                    this.transform({ BatchProcessor(batchProperties.size) }, BatchProcessor.STATE_STORE_ID)
                } catch (e: Exception) {
                    logger.error("Failed to transform stream with BatchProcessor: ${e.message}", e)
                    throw e
                }
            }
        }
    } catch (e: Exception) {
        logger.error("Error during batch processing of ModelInferRequest: ${e.message}", e)
        throw e
    }
}


/**
 * Convert the output from one model (a response) to the input of another model (a request).
 */
private fun convertToRequest(
    response: ModelInferResponse,
    desiredTensors: Set<TensorName>?,
    tensorRenaming: Map<TensorName, TensorName>,
    inputTopic: TopicName,
): ModelInferRequest {
    logger.info("Converting to request response=$response inputTopic=$inputTopic")
    return ModelInferRequest
        .newBuilder()
        .setId(response.id)
        .putAllParameters(response.parametersMap)
        .apply {
            // Loop instead of `addAllInputs` to minimise intermediate memory usage, as tensors can be large
            response.outputsList
                .forEachIndexed { idx, tensor ->
                    if (tensor.name in desiredTensors || desiredTensors == null || desiredTensors.isEmpty()) {
                        val newName = tensorRenaming
                            .getOrDefault(
                                "${inputTopic}.${tensor.name}",
                                tensor.name,
                            )
                        val convertedTensor =
                            convertOutputToInputTensor(newName, tensor, response.rawOutputContentsCount > 0)

                        addInputs(convertedTensor)
                        if (idx < response.rawOutputContentsCount) {
                            // TODO - should add in appropriate index for raw input contents!
                            addRawInputContents(
                                response.getRawOutputContents(idx)
                            )
                        }
                    }
                }
        }.build()
}

private fun convertOutputToInputTensor(
    tensorName: TensorName,
    output: ModelInferResponse.InferOutputTensor,
    rawContents: Boolean
): ModelInferRequest.InferInputTensor {
    logger.info("Started converting output to input tensor tensorName=$tensorName")
    val req = ModelInferRequest.InferInputTensor
        .newBuilder()
        .setName(tensorName)
        .setDatatype(output.datatype)
        .addAllShape(output.shapeList)
        .putAllParameters(output.parametersMap)
    if (!rawContents) {
        req.setContents(output.contents)
    }
    logger.info("Finished converting output to input tensor req=$req")
    return req.build()
}

fun <T> KStream<T, ModelInferRequest>.filterRequests(
    inputPipeline: String,
    inputTopic: TopicName,
    desiredTensors: Set<TensorName>?,
    tensorRenamingList: List<PipelineTensorMapping>
): KStream<T, ModelInferRequest> {
    val tensorRenaming = tensorRenamingList.filter { it.pipelineName.equals(inputPipeline) }.map { it.topicAndTensor to it.tensorName }.toMap()
    return this
        .mapValues { inferResponse ->
            filterRequest(
                inferResponse,
                desiredTensors,
                tensorRenaming,
                inputTopic,
            )
        }
}

private fun filterRequest(
    request: ModelInferRequest,
    desiredTensors: Set<TensorName>?,
    tensorRenaming: Map<TensorName, TensorName>,
    inputTopic: TopicName,
): ModelInferRequest {
    logger.info("Filtering request request=$request inputTopic=$inputTopic")
    return ModelInferRequest
        .newBuilder()
        .setId(request.id)
        .putAllParameters(request.parametersMap)
        .apply {
            // Loop instead of `addAllInputs` to minimise intermediate memory usage, as tensors can be large
            request.inputsList
                .forEachIndexed { idx, tensor ->
                    if (tensor.name in desiredTensors || desiredTensors == null || desiredTensors.isEmpty()) {
                        val newName = tensorRenaming
                            .getOrDefault(
                                "${inputTopic}.${tensor.name}",
                                tensor.name,
                            )

                        val convertedTensor = createInputTensor(newName, tensor, request.rawInputContentsCount > 0)

                        addInputs(convertedTensor)
                        if (idx < request.rawInputContentsCount) {
                            // TODO - should add in appropriate index for raw input contents!
                            addRawInputContents(
                                request.getRawInputContents(idx)
                            )
                        }
                    }
                }
        }.build()
}

private fun createInputTensor(
    tensorName: TensorName,
    input: ModelInferRequest.InferInputTensor,
    rawContents: Boolean
): ModelInferRequest.InferInputTensor {
    logger.info("Started creating input tensor tensorName=$tensorName input=$input")
    val req = ModelInferRequest.InferInputTensor
        .newBuilder()
        .setName(tensorName)
        .setDatatype(input.datatype)
        .addAllShape(input.shapeList)
        .putAllParameters(input.parametersMap)
    if (!rawContents) {
        req.setContents(input.contents)
    }
    logger.info("Finished creating input tensor req=$req")
    return req.build()
}


fun <T> KStream<T, ModelInferResponse>.filterResponses(
    inputPipeline: String,
    inputTopic: TopicName,
    desiredTensors: Set<TensorName>?,
    tensorRenamingList: List<PipelineTensorMapping>
): KStream<T, ModelInferResponse> {
    val tensorRenaming = tensorRenamingList.filter { it.pipelineName.equals(inputPipeline) }.map { it.topicAndTensor to it.tensorName }.toMap()
    return this
        .mapValues { inferResponse ->
            filterResponse(
                inferResponse,
                desiredTensors,
                tensorRenaming,
                inputTopic,
            )
        }
}

private fun filterResponse(
    response: ModelInferResponse,
    desiredTensors: Set<TensorName>?,
    tensorRenaming: Map<TensorName, TensorName>,
    inputTopic: TopicName,
): ModelInferResponse {
    logger.info("Filtering response response=$response inputTopic=$inputTopic")
    return ModelInferResponse
        .newBuilder()
        .setId(response.id)
        .putAllParameters(response.parametersMap)
        .apply {
            // Loop instead of `addAllInputs` to minimise intermediate memory usage, as tensors can be large
            response.outputsList
                .forEachIndexed { idx, tensor ->
                    if (tensor.name in desiredTensors || desiredTensors == null || desiredTensors.isEmpty()) {
                        val newName = tensorRenaming
                            .getOrDefault(
                                "${inputTopic}.${tensor.name}",
                                tensor.name,
                            )

                        val convertedTensor =
                            createOutputTensor(newName, tensor, response.rawOutputContentsCount > 0)

                        addOutputs(convertedTensor)
                        if (idx < response.rawOutputContentsCount) {
                            // TODO - should add in appropriate index for raw input contents!
                            addRawOutputContents(
                                response.getRawOutputContents(idx)
                            )
                        }
                    }
                }
        }.build()
}

private fun createOutputTensor(
    tensorName: TensorName,
    input: ModelInferResponse.InferOutputTensor,
    rawContents: Boolean
): ModelInferResponse.InferOutputTensor {
    logger.info("Started creating output tensor tensorName=$tensorName input=$input")
    val res = ModelInferResponse.InferOutputTensor
        .newBuilder()
        .setName(tensorName)
        .setDatatype(input.datatype)
        .addAllShape(input.shapeList)
        .putAllParameters(input.parametersMap)
    if (!rawContents) {
        res.setContents(input.contents)
    }
    logger.info("Finished creating output tensor res=$res")
    return res.build()
}

fun <T> KStream<T, ModelInferRequest>.convertToResponse(
    inputPipeline: String,
    inputTopic: TopicName,
    desiredTensors: Set<TensorName>?,
    tensorRenamingList: List<PipelineTensorMapping>
): KStream<T, ModelInferResponse> {
    val tensorRenaming = tensorRenamingList.filter { it.pipelineName.equals(inputPipeline) }.map { it.topicAndTensor to it.tensorName }.toMap()
    return this
        .mapValues { inferResponse ->
            convertToResponse(
                inferResponse,
                desiredTensors,
                tensorRenaming,
                inputTopic,
            )
        }
}

/**
 * Convert the input from one model (a request) to the output for another model (a response).
 */
private fun convertToResponse(
    request: ModelInferRequest,
    desiredTensors: Set<TensorName>?,
    tensorRenaming: Map<TensorName, TensorName>,
    inputTopic: TopicName,
): ModelInferResponse {
    logger.info("Converting to response request=$request inputTopic=$inputTopic")
    return ModelInferResponse
        .newBuilder()
        .setId(request.id)
        .putAllParameters(request.parametersMap)
        .apply {
            // Loop instead of `addAllInputs` to minimise intermediate memory usage, as tensors can be large
            request.inputsList
                .forEachIndexed { idx, tensor ->
                    if (tensor.name in desiredTensors || desiredTensors == null || desiredTensors.isEmpty()) {
                        val newName = tensorRenaming
                            .getOrDefault(
                                "${inputTopic}.${tensor.name}",
                                tensor.name,
                            )
                        val convertedTensor =
                            convertInputToOutputTensor(newName, tensor, request.rawInputContentsCount > 0)

                        addOutputs(convertedTensor)
                        if (idx < request.rawInputContentsCount) {
                            // TODO - should add in appropriate index for raw input contents!
                            addRawOutputContents(
                                request.getRawInputContents(idx)
                            )
                        }
                    }
                }
        }.build()
}

private fun convertInputToOutputTensor(
    tensorName: TensorName,
    input: ModelInferRequest.InferInputTensor,
    rawContents: Boolean
): ModelInferResponse.InferOutputTensor {
    logger.info("Started converting input to output tensor tensorName=$tensorName input=$input")
    val req = ModelInferResponse.InferOutputTensor
        .newBuilder()
        .setName(tensorName)
        .setDatatype(input.datatype)
        .addAllShape(input.shapeList)
        .putAllParameters(input.parametersMap)
    if (!rawContents) {
        req.setContents(input.contents)
    }
    logger.info("Finished converting input to output tensor req=$req")
    return req.build()
}
